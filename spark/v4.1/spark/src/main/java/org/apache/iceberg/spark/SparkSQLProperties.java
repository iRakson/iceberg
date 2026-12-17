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
package org.apache.iceberg.spark;

import java.time.Duration;

public class SparkSQLProperties {

  private SparkSQLProperties() {}

  // Controls whether vectorized reads are enabled
  public static final String VECTORIZATION_ENABLED = "spark.sql.iceberg.vectorization.enabled";

  // Controls whether to perform the nullability check during writes
  public static final String CHECK_NULLABILITY = "spark.sql.iceberg.check-nullability";
  public static final boolean CHECK_NULLABILITY_DEFAULT = true;

  // Controls whether to check the order of fields during writes
  public static final String CHECK_ORDERING = "spark.sql.iceberg.check-ordering";
  public static final boolean CHECK_ORDERING_DEFAULT = true;

  // Controls whether to preserve the existing grouping of data while planning splits
  public static final String PRESERVE_DATA_GROUPING =
      "spark.sql.iceberg.planning.preserve-data-grouping";
  public static final boolean PRESERVE_DATA_GROUPING_DEFAULT = false;

  // Controls whether to push down aggregate (MAX/MIN/COUNT) to Iceberg
  public static final String AGGREGATE_PUSH_DOWN_ENABLED =
      "spark.sql.iceberg.aggregate-push-down.enabled";
  public static final boolean AGGREGATE_PUSH_DOWN_ENABLED_DEFAULT = true;

  // Controls write distribution mode
  public static final String DISTRIBUTION_MODE = "spark.sql.iceberg.distribution-mode";

  // Controls the WAP ID used for write-audit-publish workflow.
  // When set, new snapshots will be staged with this ID in snapshot summary.
  public static final String WAP_ID = "spark.wap.id";

  // Controls the WAP branch used for write-audit-publish workflow.
  // When set, new snapshots will be committed to this branch.
  public static final String WAP_BRANCH = "spark.wap.branch";

  // Controls write compress options
  public static final String COMPRESSION_CODEC = "spark.sql.iceberg.compression-codec";
  public static final String COMPRESSION_LEVEL = "spark.sql.iceberg.compression-level";
  public static final String COMPRESSION_STRATEGY = "spark.sql.iceberg.compression-strategy";

  // Overrides the data planning mode
  public static final String DATA_PLANNING_MODE = "spark.sql.iceberg.data-planning-mode";

  // Overrides the delete planning mode
  public static final String DELETE_PLANNING_MODE = "spark.sql.iceberg.delete-planning-mode";

  // Overrides the advisory partition size
  public static final String ADVISORY_PARTITION_SIZE = "spark.sql.iceberg.advisory-partition-size";

  // Controls whether to report locality information to Spark while allocating input partitions
  public static final String LOCALITY = "spark.sql.iceberg.locality.enabled";

  public static final String EXECUTOR_CACHE_ENABLED = "spark.sql.iceberg.executor-cache.enabled";
  public static final boolean EXECUTOR_CACHE_ENABLED_DEFAULT = true;

  // Controls whether to enable executor cache for delete files
  public static final String EXECUTOR_CACHE_DELETE_FILES_ENABLED =
      "spark.sql.iceberg.executor-cache.delete-files.enabled";
  public static final boolean EXECUTOR_CACHE_DELETE_FILES_ENABLED_DEFAULT = true;

  public static final String EXECUTOR_CACHE_TIMEOUT = "spark.sql.iceberg.executor-cache.timeout";
  public static final Duration EXECUTOR_CACHE_TIMEOUT_DEFAULT = Duration.ofMinutes(10);

  public static final String EXECUTOR_CACHE_MAX_ENTRY_SIZE =
      "spark.sql.iceberg.executor-cache.max-entry-size";
  public static final long EXECUTOR_CACHE_MAX_ENTRY_SIZE_DEFAULT = 64 * 1024 * 1024; // 64 MB

  public static final String EXECUTOR_CACHE_MAX_TOTAL_SIZE =
      "spark.sql.iceberg.executor-cache.max-total-size";
  public static final long EXECUTOR_CACHE_MAX_TOTAL_SIZE_DEFAULT = 128 * 1024 * 1024; // 128 MB

  // Controls whether to merge schema during write operation
  public static final String MERGE_SCHEMA = "spark.sql.iceberg.merge-schema";
  public static final boolean MERGE_SCHEMA_DEFAULT = false;

  public static final String EXECUTOR_CACHE_LOCALITY_ENABLED =
      "spark.sql.iceberg.executor-cache.locality.enabled";
  public static final boolean EXECUTOR_CACHE_LOCALITY_ENABLED_DEFAULT = false;

  // Controls whether to report available column statistics to Spark for query optimization.
  public static final String REPORT_COLUMN_STATS = "spark.sql.iceberg.report-column-stats";
  public static final boolean REPORT_COLUMN_STATS_DEFAULT = true;

  // Rely on identifier fields as a PRIMARY KEY constraint for query optimization (not enforced)
  public static final String IDENTIFIER_FIELDS_RELY = "spark.sql.iceberg.identifier-fields-rely";

  // Prefix for custom snapshot properties
  public static final String SNAPSHOT_PROPERTY_PREFIX = "spark.sql.iceberg.snapshot-property.";

  // Controls whether adaptive split sizing is enabled
  public static final String READ_ADAPTIVE_SPLIT_SIZE_ENABLED =
      "spark.sql.iceberg.read.adaptive-split-size.enabled";

  // Overrides the split target size for scan planning
  public static final String READ_SPLIT_SIZE = "spark.sql.iceberg.read.split-size";

  // Overrides the parallelism used for adaptive split sizing. When unset, the parallelism
  // defaults to max(spark.default.parallelism, spark.sql.shuffle.partitions).
  public static final String READ_ADAPTIVE_SPLIT_SIZE_PARALLELISM =
      "spark.sql.iceberg.read.adaptive-split-size.parallelism";

  // Controls whether to enable async micro batch planning for session
  public static final String ASYNC_MICRO_BATCH_PLANNING_ENABLED =
      "spark.sql.iceberg.async-micro-batch-planning-enabled";
  public static final boolean ASYNC_MICRO_BATCH_PLANNING_ENABLED_DEFAULT = false;

  // Controls whether to shred variant columns during write operations
  public static final String SHRED_VARIANTS = "spark.sql.iceberg.shred-variants";

  // Controls the buffer size for variant schema inference during writes
  // This determines how many rows are buffered before inferring shredded schema
  public static final String VARIANT_INFERENCE_BUFFER_SIZE =
      "spark.sql.iceberg.variant-inference-buffer-size";

  // Controls how a view's stored schema is applied to the columns its SQL produces
  public static final String VIEW_SCHEMA_BINDING_MODE =
      "spark.sql.iceberg.view.schema-binding-mode";

  // Permits only widening casts
  public static final String VIEW_SCHEMA_MODE_BINDING = "BINDING";

  // Permits any ANSI cast, which can truncate values or fail at runtime
  public static final String VIEW_SCHEMA_MODE_COMPENSATION = "COMPENSATION";

  // Controls whether runtime filters (e.g. from dynamic partition pruning) are also evaluated
  // against per-file column bounds, which lets join keys that are not partition source columns
  // prune data files at runtime
  public static final String RUNTIME_FILTER_FILE_METRICS_ENABLED =
      "spark.sql.iceberg.runtime-filter.file-metrics.enabled";
  public static final boolean RUNTIME_FILTER_FILE_METRICS_ENABLED_DEFAULT = false;

  // Columns are offered for file-metrics runtime filtering only if the scan reads at least this
  // many bytes: on small scans the time saved does not cover the wait for the filtering side
  public static final String RUNTIME_FILTER_FILE_METRICS_MIN_SCAN_SIZE =
      "spark.sql.iceberg.runtime-filter.file-metrics.min-scan-size-bytes";
  public static final long RUNTIME_FILTER_FILE_METRICS_MIN_SCAN_SIZE_DEFAULT = 1L << 30; // 1 GiB

  // A column is offered for file-metrics runtime filtering only if the files are clustered on it:
  // on average, a file's [lower, upper] range overlaps at most this percentage of the scan's files
  public static final String RUNTIME_FILTER_FILE_METRICS_MAX_OVERLAP_PERCENT =
      "spark.sql.iceberg.runtime-filter.file-metrics.max-overlap-percent";
  public static final int RUNTIME_FILTER_FILE_METRICS_MAX_OVERLAP_PERCENT_DEFAULT = 50;

  // A runtime filter on a column offered for file-metrics filtering is applied only if it is
  // selective: by file bounds, it keeps at most this percentage of the scan's files. Filters that
  // keep more files are dropped, so they add no file or row-group filtering work
  public static final String RUNTIME_FILTER_FILE_METRICS_MAX_SELECTIVITY_PERCENT =
      "spark.sql.iceberg.runtime-filter.file-metrics.max-selectivity-percent";
  public static final int RUNTIME_FILTER_FILE_METRICS_MAX_SELECTIVITY_PERCENT_DEFAULT = 90;

  // Controls whether applied file-metrics runtime filters are also used to skip Parquet row groups
  // (by row-group min/max, dictionaries and bloom filters) in the files that are read
  public static final String RUNTIME_FILTER_FILE_METRICS_ROW_GROUP_FILTERING_ENABLED =
      "spark.sql.iceberg.runtime-filter.file-metrics.row-group-filtering.enabled";
  public static final boolean RUNTIME_FILTER_FILE_METRICS_ROW_GROUP_FILTERING_ENABLED_DEFAULT =
      true;

  // Cadence: write-time table statistics. These keys are shared with Spark's Cadence for V1
  // tables, so one switch turns statistics collection on for every table type.
  public static final String CADENCE_STATS_ENABLED = "spark.sql.cadence.enabled";
  public static final boolean CADENCE_STATS_ENABLED_DEFAULT = false;

  // Comma-separated column names to collect statistics on; empty means the first max-columns
  // supported columns
  public static final String CADENCE_STATS_COLUMNS = "spark.sql.cadence.writeStats.columns";

  // Comma-separated column groups to keep a distinct count and key sketch for, each written as
  // column names joined by '+', such as a+b,c+d; a group applies to the tables that have all of
  // its columns
  public static final String CADENCE_STATS_COLUMN_GROUPS =
      "spark.sql.cadence.writeStats.columnGroups";

  public static final String CADENCE_STATS_MAX_COLUMNS = "spark.sql.cadence.writeStats.maxColumns";
  public static final int CADENCE_STATS_MAX_COLUMNS_DEFAULT = 32;

  // log2 of the theta sketches' nominal entries
  public static final String CADENCE_STATS_NDV_LG_K = "spark.sql.cadence.writeStats.ndv.lgK";
  public static final int CADENCE_STATS_NDV_LG_K_DEFAULT = 12;

  // Upper bound on one write task's sketch bytes (a size string such as 256k)
  public static final String CADENCE_STATS_MAX_TASK_SKETCH_BYTES =
      "spark.sql.cadence.writeStats.maxTaskSketchBytes";
  public static final String CADENCE_STATS_MAX_TASK_SKETCH_BYTES_DEFAULT = "256k";

  // Upper bound on the sketch bytes of all of a write's tasks together; each task may use this
  // divided by the number of tasks, if that is more than the per-task bound
  public static final String CADENCE_STATS_MAX_JOB_SKETCH_BYTES =
      "spark.sql.cadence.writeStats.maxJobSketchBytes";
  public static final String CADENCE_STATS_MAX_JOB_SKETCH_BYTES_DEFAULT = "128m";

  // How many snapshots without statistics (appends and compactions only) a scan may look back
  // through to an ancestor's statistics
  public static final String CADENCE_STATS_MAX_SNAPSHOT_LAG =
      "spark.sql.iceberg.cadence.stats.max-snapshot-lag";
  public static final int CADENCE_STATS_MAX_SNAPSHOT_LAG_DEFAULT = 10;

  // Whether a scan whose files were pruned by filters reports the bounds and null counts of the
  // files it reads, from their metrics, in place of those of the whole table. It needs the planned
  // tasks to carry the metrics, which they do for the columns of file-level runtime filters
  // (spark.sql.iceberg.runtime-filter.file-metrics.enabled)
  public static final String CADENCE_STATS_SCAN_BOUNDS =
      "spark.sql.iceberg.cadence.stats.scan-bounds.enabled";
  public static final boolean CADENCE_STATS_SCAN_BOUNDS_DEFAULT = false;

  // Whether a write that replaces only part of a table (a dynamic partition overwrite, an overwrite
  // by a filter) keeps the table's statistics: the new rows' statistics are merged onto the
  // previous ones. Distinct counts and bounds then still cover the replaced rows (they can only be
  // too high or too wide), null counts and lengths are scaled to the rows that remain
  public static final String CADENCE_STATS_PARTIAL_OVERWRITE =
      "spark.sql.iceberg.cadence.stats.partial-overwrite.enabled";
  public static final boolean CADENCE_STATS_PARTIAL_OVERWRITE_DEFAULT = false;

  // Statistics are no longer kept across partial overwrites once the rows replaced since they were
  // last exact exceed this fraction of the table's rows
  public static final String CADENCE_STATS_MAX_REPLACED_FRACTION =
      "spark.sql.iceberg.cadence.stats.partial-overwrite.max-replaced-fraction";
  public static final String CADENCE_STATS_MAX_REPLACED_FRACTION_DEFAULT = "0.2";
}
