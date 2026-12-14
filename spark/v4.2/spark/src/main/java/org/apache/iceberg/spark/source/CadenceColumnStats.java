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

/**
 * Cadence statistics for one column, keyed by Iceberg field id.
 *
 * <p>Two independent parts, each optional:
 *
 * <ul>
 *   <li>counts: null count, non-null count, the sum and maximum of value lengths (string and binary
 *       columns), and lower/upper bounds in Iceberg's single-value serialization. Bounds are null
 *       when the type has no tracked bounds (string, binary) or no non-null value was seen.
 *   <li>a compact theta sketch of the values' single-value serialization, the same hashing as the
 *       {@code apache-datasketches-theta-v1} Puffin blob that Iceberg's {@code compute_table_stats}
 *       and Trino write, so sketches from any of them can be unioned.
 * </ul>
 *
 * <p>A column read from a theta-only statistics file (for example one written by {@code
 * compute_table_stats}) has a sketch but no counts.
 */
final class CadenceColumnStats implements Serializable {
  private final int fieldId;
  private final boolean hasCounts;
  private final long nullCount;
  private final long nonNullCount;
  private final long sumLen;
  private final long maxLen;
  private final byte[] lower;
  private final byte[] upper;
  private final byte[] sketch;

  CadenceColumnStats(
      int fieldId,
      boolean hasCounts,
      long nullCount,
      long nonNullCount,
      long sumLen,
      long maxLen,
      byte[] lower,
      byte[] upper,
      byte[] sketch) {
    this.fieldId = fieldId;
    this.hasCounts = hasCounts;
    this.nullCount = nullCount;
    this.nonNullCount = nonNullCount;
    this.sumLen = sumLen;
    this.maxLen = maxLen;
    this.lower = lower;
    this.upper = upper;
    this.sketch = sketch;
  }

  static CadenceColumnStats sketchOnly(int fieldId, byte[] sketch) {
    return new CadenceColumnStats(fieldId, false, 0L, 0L, 0L, 0L, null, null, sketch);
  }

  CadenceColumnStats withSketch(byte[] newSketch) {
    return new CadenceColumnStats(
        fieldId, hasCounts, nullCount, nonNullCount, sumLen, maxLen, lower, upper, newSketch);
  }

  CadenceColumnStats withoutSketch() {
    return withSketch(null);
  }

  int fieldId() {
    return fieldId;
  }

  boolean hasCounts() {
    return hasCounts;
  }

  long nullCount() {
    return nullCount;
  }

  long nonNullCount() {
    return nonNullCount;
  }

  long sumLen() {
    return sumLen;
  }

  long maxLen() {
    return maxLen;
  }

  /** Lower bound in Iceberg single-value serialization, or null if unknown or not tracked. */
  byte[] lower() {
    return lower;
  }

  /** Upper bound in Iceberg single-value serialization, or null if unknown or not tracked. */
  byte[] upper() {
    return upper;
  }

  /** Compact theta sketch bytes, or null if there is no sketch. */
  byte[] sketch() {
    return sketch;
  }
}
