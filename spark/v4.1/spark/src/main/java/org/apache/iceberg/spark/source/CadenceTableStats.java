/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.iceberg.spark.source;

import java.io.Serializable;
import java.util.Map;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;

/**
 * Cadence statistics for a set of rows: one write task's rows, one write's rows, or a whole table.
 * Column statistics are keyed by Iceberg field id. {@code failure} is set when a write task could
 * not collect statistics; the task's data is unaffected.
 */
final class CadenceTableStats implements Serializable {
  private final long rowCount;
  private final Map<Integer, CadenceColumnStats> columns;
  private final String failure;

  CadenceTableStats(long rowCount, Map<Integer, CadenceColumnStats> columns) {
    this(rowCount, columns, null);
  }

  private CadenceTableStats(
      long rowCount, Map<Integer, CadenceColumnStats> columns, String failure) {
    this.rowCount = rowCount;
    this.columns = ImmutableMap.copyOf(columns);
    this.failure = failure;
  }

  static CadenceTableStats failed(String failure) {
    return new CadenceTableStats(0L, ImmutableMap.of(), failure);
  }

  static CadenceTableStats empty() {
    return new CadenceTableStats(0L, ImmutableMap.of());
  }

  long rowCount() {
    return rowCount;
  }

  Map<Integer, CadenceColumnStats> columns() {
    return columns;
  }

  String failure() {
    return failure;
  }
}
