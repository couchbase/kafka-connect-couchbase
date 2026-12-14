/*
 * Copyright 2026 Couchbase, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.couchbase.connect.kafka.handler.sink;

import com.couchbase.client.core.deps.com.fasterxml.jackson.databind.node.ObjectNode;
import com.couchbase.client.core.error.CouchbaseException;
import com.couchbase.client.java.ReactiveCluster;
import com.couchbase.client.java.ReactiveCollection;
import com.couchbase.client.java.json.JsonObject;
import com.couchbase.client.java.query.QueryMetaData;
import com.couchbase.client.java.query.QueryOptions;
import com.couchbase.client.java.query.QueryStatus;
import com.couchbase.client.java.query.ReactiveQueryResult;
import com.couchbase.connect.kafka.config.sink.CouchbaseSinkConfig;
import com.couchbase.connect.kafka.util.Keyspace;
import org.apache.kafka.connect.sink.SinkRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;

import static com.couchbase.connect.kafka.util.config.ConfigHelper.keyName;
import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class N1qlSinkHandlerTest {
  private final List<Query> executedQueries = new ArrayList<>();
  // How the mocked query service answers each statement; succeeds unless a test says otherwise.
  private Function<String, ReactiveQueryResult> resultForStatement;
  private ReactiveCluster cluster;
  private ReactiveCollection collection;

  @BeforeEach
  void setUp() {
    resultForStatement = N1qlSinkHandlerTest::success;

    cluster = mock(ReactiveCluster.class);
    when(cluster.query(anyString(), any(QueryOptions.class))).thenAnswer(invocation -> {
      String statement = invocation.getArgument(0);
      QueryOptions options = invocation.getArgument(1);
      executedQueries.add(new Query(statement, options.build().namedParameters()));
      return Mono.just(resultForStatement.apply(statement));
    });

    collection = mock(ReactiveCollection.class);
    when(collection.bucketName()).thenReturn("my-bucket");
    when(collection.scopeName()).thenReturn("_default");
    when(collection.name()).thenReturn("_default");
  }

  @Test
  void actionCompletesOnlyWhenQueryCompletes() {
    Sinks.Many<JsonObject> rows = Sinks.many().unicast().onBackpressureBuffer();
    Sinks.One<QueryMetaData> metaData = Sinks.one();
    resultForStatement = statement -> result(rows.asFlux(), metaData.asMono());

    SinkAction action = handle(handler("UPDATE", false));
    AtomicBoolean completed = new AtomicBoolean();
    action.action().doOnSuccess(it -> completed.set(true)).subscribe();

    assertEquals(1, executedQueries.size());
    assertFalse(completed.get(), "action completed before the query service sent the rows");

    rows.tryEmitNext(JsonObject.create().put("id", "my-id"));
    rows.tryEmitComplete();
    assertFalse(completed.get(), "action completed before the query service finished the response");

    metaData.tryEmitValue(metaData(QueryStatus.SUCCESS));
    assertTrue(completed.get());
  }

  @Test
  void lateQueryErrorFailsAction() {
    // The query service can report an error after it has started the response, for example
    // a CAS mismatch when another writer changes the document. The SDK then fails the rows,
    // but still completes the metadata (with status ERRORS). That must fail the action,
    // so the record is retried.
    resultForStatement = N1qlSinkHandlerTest::lateError;

    for (Mode mode : Mode.values()) {
      SinkAction action = handle(handler(mode.operation, mode.createDocuments));
      CouchbaseException e = assertThrows(CouchbaseException.class, () -> action.action().block(), mode.name());
      assertEquals("late query error", e.getMessage(), mode.name());
    }
  }

  @Test
  void cancelledStatementFailsActionEvenIfRowsComplete() {
    // A cancelled statement ends with status STOPPED but reports no errors,
    // so the rows complete normally and only the status says it failed.
    resultForStatement = statement -> result(rows(statement), Mono.just(metaData(QueryStatus.STOPPED)));

    for (Mode mode : Mode.values()) {
      SinkAction action = handle(handler(mode.operation, mode.createDocuments));
      CouchbaseException e = assertThrows(CouchbaseException.class, () -> action.action().block(), mode.name());
      assertTrue(e.getMessage().contains("status STOPPED"), e.getMessage());
      assertEquals(1, executedQueries.size(), mode.name());
    }
  }

  /**
   * Every way the handler can write a document.
   */
  private enum Mode {
    UPDATE("UPDATE", false),
    UPDATE_WHERE("UPDATE_WHERE", false),
    MERGE("UPDATE", true),
    ;

    final String operation;
    final boolean createDocuments;

    Mode(String operation, boolean createDocuments) {
      this.operation = operation;
      this.createDocuments = createDocuments;
    }
  }

  /**
   * A query that succeeds, the way SDK 3.13.1 reports it.
   */
  private static ReactiveQueryResult success(String statement) {
    return result(rows(statement), Mono.just(metaData(QueryStatus.SUCCESS)));
  }

  /**
   * A query whose error arrives after the response has started, the way SDK 3.13.1 reports it:
   * the rows fail (after any rows the statement returned before the error), but the metadata
   * completes normally with status ERRORS.
   */
  private static ReactiveQueryResult lateError(String statement) {
    return result(
        rows(statement).concatWith(Flux.error(new CouchbaseException("late query error"))),
        Mono.just(metaData(QueryStatus.ERRORS)));
  }

  /**
   * The rows the statement returns: the document ID for an UPDATE ("RETURNING meta().id"),
   * and none for a MERGE.
   */
  private static Flux<JsonObject> rows(String statement) {
    return statement.contains("RETURNING meta().id")
        ? Flux.just(JsonObject.create().put("id", "my-id"))
        : Flux.empty();
  }

  private static ReactiveQueryResult result(Flux<JsonObject> rows, Mono<QueryMetaData> metaData) {
    ReactiveQueryResult result = mock(ReactiveQueryResult.class);
    when(result.rowsAsObject()).thenReturn(rows);
    when(result.metaData()).thenReturn(metaData);
    return result;
  }

  private static QueryMetaData metaData(QueryStatus status) {
    QueryMetaData metaData = mock(QueryMetaData.class);
    when(metaData.status()).thenReturn(status);
    when(metaData.requestId()).thenReturn("my-request-id");
    when(metaData.warnings()).thenReturn(Collections.emptyList());
    return metaData;
  }

  private N1qlSinkHandler handler(String operation, boolean createDocuments) {
    Map<String, String> props = new HashMap<>();
    props.put(keyName(CouchbaseSinkConfig.class, CouchbaseSinkConfig::seedNodes), "127.0.0.1");
    props.put(keyName(CouchbaseSinkConfig.class, CouchbaseSinkConfig::username), "user");
    props.put(keyName(CouchbaseSinkConfig.class, CouchbaseSinkConfig::password), "pass");
    props.put(keyName(CouchbaseSinkConfig.class, CouchbaseSinkConfig::bucket), "my-bucket");
    props.put(keyName(CouchbaseSinkConfig.class, CouchbaseSinkConfig::n1qlOperation), operation);
    props.put(keyName(CouchbaseSinkConfig.class, CouchbaseSinkConfig::n1qlCreateDocument), String.valueOf(createDocuments));
    props.put(keyName(CouchbaseSinkConfig.class, CouchbaseSinkConfig::n1qlWhereFields), "name");

    N1qlSinkHandler handler = new N1qlSinkHandler();
    handler.init(new SinkHandlerContext(cluster, props));
    return handler;
  }

  /**
   * Handles one message, returning the action without running it.
   */
  private SinkAction handle(N1qlSinkHandler handler) {
    SinkRecord record = new SinkRecord("my-topic", 0, null, "my-id", null, null, 0);
    SinkDocument doc = new SinkDocument("my-id", "{\"name\":\"Alice\"}".getBytes(UTF_8));
    SinkHandlerParams params = new SinkHandlerParams(
        cluster, collection, new Keyspace("my-bucket", "_default", "_default"), record, doc, Optional.empty(), options -> {
    });

    executedQueries.clear();
    return handler.handle(params);
  }

  private static class Query {
    final String statement;
    final ObjectNode params;

    Query(String statement, ObjectNode params) {
      this.statement = statement;
      this.params = params;
    }
  }
}
