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
import java.util.List;
import java.util.Map;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;

/**
 * Cadence statistics for a set of rows: one write task's rows, one write's rows, or a whole table.
 * Column statistics are keyed by Iceberg field id. {@code failure} is set when a write task could
 * not collect statistics; the task's data is unaffected.
 *
 * <p>{@code groups} holds, per column group, a compact theta sketch of the value tuples of the rows
 * in which every column of the group is non-null (see {@link CadenceStatsCollector} for the tuple
 * encoding). A group is keyed by its columns' field ids in the group's order: the order is part of
 * the encoding, so the same columns in another order are another group.
 */
final class CadenceTableStats implements Serializable {
  private final long rowCount;
  private final Map<Integer, CadenceColumnStats> columns;
  private final Map<List<Integer>, byte[]> groups;
  private final String failure;

  CadenceTableStats(long rowCount, Map<Integer, CadenceColumnStats> columns) {
    this(rowCount, columns, ImmutableMap.of(), null);
  }

  CadenceTableStats(
      long rowCount, Map<Integer, CadenceColumnStats> columns, Map<List<Integer>, byte[]> groups) {
    this(rowCount, columns, groups, null);
  }

  private CadenceTableStats(
      long rowCount,
      Map<Integer, CadenceColumnStats> columns,
      Map<List<Integer>, byte[]> groups,
      String failure) {
    this.rowCount = rowCount;
    this.columns = ImmutableMap.copyOf(columns);
    ImmutableMap.Builder<List<Integer>, byte[]> groupsBuilder = ImmutableMap.builder();
    groups.forEach((fieldIds, sketch) -> groupsBuilder.put(ImmutableList.copyOf(fieldIds), sketch));
    this.groups = groupsBuilder.build();
    this.failure = failure;
  }

  static CadenceTableStats failed(String failure) {
    return new CadenceTableStats(0L, ImmutableMap.of(), ImmutableMap.of(), failure);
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

  /** Compact theta sketch bytes of each column group's value tuples, by the group's field ids. */
  Map<List<Integer>, byte[]> groups() {
    return groups;
  }

  String failure() {
    return failure;
  }
}
