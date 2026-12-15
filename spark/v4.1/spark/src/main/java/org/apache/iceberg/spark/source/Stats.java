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

import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.stream.Collectors;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.spark.sql.connector.expressions.NamedReference;
import org.apache.spark.sql.connector.read.Statistics;
import org.apache.spark.sql.connector.read.colstats.ColumnStatistics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * The statistics a scan reports to Spark.
 *
 * <p>Besides Spark's {@link Statistics}, it offers {@link #columnGroupDistinctCounts()} and {@link
 * #keySketch(List)} for join estimation. Spark has no interface for these and calls them by
 * reflection, which is why the class and both methods are public and their signatures must not
 * change.
 */
public class Stats implements Statistics {
  private static final Logger LOG = LoggerFactory.getLogger(Stats.class);

  private final OptionalLong sizeInBytes;
  private final OptionalLong numRows;
  private final Map<NamedReference, ColumnStatistics> colstats;
  private final CadenceStatsServing.Served served;
  // what keySketch answered, by lower-case column names; an empty Optional for "none"
  private final Map<List<String>, Optional<byte[]>> keySketches = Maps.newHashMap();

  Stats(long sizeInBytes, long numRows, Map<NamedReference, ColumnStatistics> colstats) {
    this.sizeInBytes = OptionalLong.of(sizeInBytes);
    this.numRows = OptionalLong.of(numRows);
    this.colstats = colstats;
    this.served = CadenceStatsServing.Served.NONE;
  }

  Stats(long sizeInBytes, long numRows, CadenceStatsServing.Served served) {
    this.sizeInBytes = OptionalLong.of(sizeInBytes);
    this.numRows = OptionalLong.of(numRows);
    this.colstats = served.columnStats();
    this.served = served;
  }

  @Override
  public OptionalLong sizeInBytes() {
    return sizeInBytes;
  }

  @Override
  public OptionalLong numRows() {
    return numRows;
  }

  @Override
  public Map<NamedReference, ColumnStatistics> columnStats() {
    return colstats;
  }

  /**
   * The number of distinct value tuples of each column group the scanned table has statistics for,
   * over the rows in which every column of the group is non-null (as {@code count(DISTINCT a, b)}
   * counts them), capped by the scan's row count. Keys are the table's top-level column names in
   * the group's order. Empty if there are none or column statistics are not reported.
   */
  public Map<List<String>, Long> columnGroupDistinctCounts() {
    return served.groupDistinctCounts();
  }

  /**
   * The serialized compact theta sketch (DataSketches, default seed) of a column's values, for one
   * name, or of the value tuples of the column group with exactly these columns in this order.
   * Names match case-insensitively. Sketches of the same columns of two tables hash values the same
   * way, so they can be intersected to estimate the keys a join matches.
   *
   * <p>Returns null if there is no such sketch, it cannot be read, or column statistics are not
   * reported. The sketch is read from the table's statistics file on the first call for the
   * columns, and never by {@code estimateStatistics} itself.
   */
  public byte[] keySketch(List<String> columnNames) {
    try {
      List<String> key =
          columnNames.stream()
              .map(name -> name.toLowerCase(Locale.ROOT))
              .collect(Collectors.toList());
      Optional<byte[]> sketch;
      synchronized (keySketches) {
        sketch = keySketches.get(key);
        if (sketch == null) {
          sketch = load(columnNames);
          keySketches.put(key, sketch);
        }
      }

      // a copy: the bytes are shared with other scans of the snapshot
      return sketch.map(byte[]::clone).orElse(null);
    } catch (RuntimeException e) {
      // null names, or a list that cannot be read
      return null;
    }
  }

  private Optional<byte[]> load(List<String> columnNames) {
    try {
      return Optional.ofNullable(served.keySketch(columnNames));
    } catch (RuntimeException e) {
      // statistics only help planning: an unreadable statistics file must not fail the query
      LOG.warn("Cannot read the key sketch of columns {}, planning without it", columnNames, e);
      return Optional.empty();
    }
  }
}
