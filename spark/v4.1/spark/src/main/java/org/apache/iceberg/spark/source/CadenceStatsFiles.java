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

import com.fasterxml.jackson.databind.JsonNode;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.iceberg.BlobMetadata;
import org.apache.iceberg.GenericBlobMetadata;
import org.apache.iceberg.GenericStatisticsFile;
import org.apache.iceberg.HasTableOperations;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.SnapshotSummary;
import org.apache.iceberg.StatisticsFile;
import org.apache.iceberg.Table;
import org.apache.iceberg.io.OutputFile;
import org.apache.iceberg.puffin.Blob;
import org.apache.iceberg.puffin.Puffin;
import org.apache.iceberg.puffin.PuffinCompressionCodec;
import org.apache.iceberg.puffin.PuffinReader;
import org.apache.iceberg.puffin.PuffinWriter;
import org.apache.iceberg.puffin.StandardBlobTypes;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableMap;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.util.JsonUtil;
import org.apache.iceberg.util.Pair;
import org.apache.iceberg.util.PropertyUtil;

/**
 * Reads and writes Cadence statistics as Iceberg statistics files (Puffin), one per snapshot.
 *
 * <p>A file holds, for the snapshot it is registered for:
 *
 * <ul>
 *   <li>one {@code apache-datasketches-theta-v1} blob per column, with the {@code ndv} property:
 *       the standard NDV blob, readable by any engine that reads Iceberg statistics;
 *   <li>one {@value #CADENCE_BLOB_TYPE} blob: per column counts, lengths and bounds as JSON, and as
 *       properties the row count, the operation that produced the statistics, for an append or a
 *       partial overwrite the snapshot whose statistics it was merged onto, and the number of rows
 *       replaced by partial overwrites since the statistics were last exact;
 *   <li>one {@value #GROUP_BLOB_TYPE} blob per column group, with the {@code ndv} property: a theta
 *       sketch of the group's value tuples, its fields being the group's field ids in the group's
 *       order. Not the standard theta type: readers of that type (Iceberg's own Spark scans among
 *       them) take a blob's first field as the column it counts, and would report the group's
 *       distinct count as that column's.
 * </ul>
 *
 * <p>A file is valid for its snapshot only if its lineage still holds (see {@link #isValid}): an
 * Iceberg commit that is retried after a concurrent commit keeps its snapshot id but gets a new
 * parent, and statistics merged onto the old parent then miss the concurrent commit's rows. Files
 * without a Cadence blob (written by {@code compute_table_stats} or another engine) are trusted as
 * computed for their snapshot. Column group blobs are only read from files with a Cadence blob, so
 * the same check covers them.
 */
final class CadenceStatsFiles {
  static final String CADENCE_BLOB_TYPE = "odp-cadence-column-stats-v1";
  static final String GROUP_BLOB_TYPE = "odp-cadence-column-group-theta-v1";
  static final String NDV_PROPERTY = "ndv";
  static final String ROW_COUNT_PROPERTY = "row-count";
  static final String WRITE_OP_PROPERTY = "write-op";
  static final String BASE_SNAPSHOT_PROPERTY = "base-snapshot-id";
  static final String APPEND = "append";
  static final String OVERWRITE = "overwrite";
  static final String PARTIAL_OVERWRITE = "partial-overwrite";
  static final String REPLACED_ROWS_PROPERTY = "replaced-rows";
  private static final String NO_BASE = "none";

  // Statistics files are immutable, so what was read from one can be kept.
  private static final Cache<String, Summary> SUMMARIES =
      Caffeine.newBuilder().maximumSize(256).build();

  // Sketches that planning asked for, by file and blob: every query planned against a snapshot
  // asks for the same few.
  private static final Cache<String, byte[]> SKETCHES =
      Caffeine.newBuilder()
          .maximumWeight(64L * 1024 * 1024)
          .weigher((String key, byte[] sketch) -> key.length() + sketch.length)
          .build();

  private CadenceStatsFiles() {}

  /** The statistics file registered for a snapshot, if any. */
  static Optional<StatisticsFile> fileFor(Table table, Snapshot snapshot) {
    return table.statisticsFiles().stream()
        .filter(file -> file.snapshotId() == snapshot.snapshotId())
        .reduce((first, second) -> second);
  }

  /**
   * Whether a statistics file still describes its snapshot. For a Cadence file: its row count
   * matches the snapshot's total records, and the base of an append or a partial overwrite is the
   * snapshot's parent.
   */
  static boolean isValid(Snapshot snapshot, StatisticsFile file) {
    Optional<BlobMetadata> cadence = cadenceBlob(file);
    if (cadence.isEmpty()) {
      return true;
    }

    Map<String, String> props = cadence.get().properties();
    long totalRecords = totalRecords(snapshot);
    String rowCount = props.get(ROW_COUNT_PROPERTY);
    if (rowCount == null || (totalRecords >= 0 && Long.parseLong(rowCount) != totalRecords)) {
      return false;
    }

    String writeOp = props.get(WRITE_OP_PROPERTY);
    if (APPEND.equals(writeOp) || PARTIAL_OVERWRITE.equals(writeOp)) {
      String parent = snapshot.parentId() == null ? NO_BASE : String.valueOf(snapshot.parentId());
      return parent.equals(props.get(BASE_SNAPSHOT_PROPERTY));
    }

    return OVERWRITE.equals(writeOp);
  }

  /**
   * The rows replaced by partial overwrites since the statistics in a snapshot's file were last
   * exact; 0 for a file that does not record it.
   */
  static long replacedRows(Table table, Snapshot snapshot) {
    return fileFor(table, snapshot)
        .flatMap(CadenceStatsFiles::cadenceBlob)
        .map(blob -> blob.properties().get(REPLACED_ROWS_PROPERTY))
        .map(Long::parseLong)
        .orElse(0L);
  }

  /** The snapshot's total record count from its summary, or -1 if it is not recorded. */
  static long totalRecords(Snapshot snapshot) {
    return PropertyUtil.propertyAsLong(snapshot.summary(), SnapshotSummary.TOTAL_RECORDS_PROP, -1L);
  }

  /**
   * Statistics with sketches for merging a write onto, if the snapshot has a valid statistics file.
   * A file without a Cadence blob yields sketches only, with the snapshot's total records as the
   * row count.
   */
  static Optional<CadenceTableStats> loadForMerge(Table table, Snapshot snapshot) {
    return fileFor(table, snapshot)
        .filter(file -> isValid(snapshot, file))
        .map(file -> readForMerge(table, snapshot, file));
  }

  /**
   * What serving needs from a statistics file, without reading sketches: NDV from the theta blobs'
   * {@code ndv} property, and the Cadence blob's counts. Cached by file path.
   */
  static Summary loadSummary(Table table, Snapshot snapshot, StatisticsFile file) {
    return SUMMARIES.get(cacheKey(file), key -> readSummary(table, snapshot, file));
  }

  // The path alone is not enough: nothing stops two files (say, of different tables restored
  // from the same backup) from sharing one.
  private static String cacheKey(StatisticsFile file) {
    return String.join(
        "|",
        file.path(),
        String.valueOf(file.snapshotId()),
        String.valueOf(file.fileSizeInBytes()),
        file.blobMetadata().stream()
            .map(blob -> blob.type() + blob.fields() + blob.properties())
            .collect(Collectors.joining(",")));
  }

  /** Serving view of a statistics file. */
  static final class Summary {
    private final long rowCount;
    private final Map<Integer, Long> ndvs;
    private final Map<Integer, CadenceColumnStats> counts;
    private final Map<List<Integer>, Long> groupNdvs;

    Summary(
        long rowCount,
        Map<Integer, Long> ndvs,
        Map<Integer, CadenceColumnStats> counts,
        Map<List<Integer>, Long> groupNdvs) {
      this.rowCount = rowCount;
      this.ndvs = ImmutableMap.copyOf(ndvs);
      this.counts = ImmutableMap.copyOf(counts);
      this.groupNdvs = ImmutableMap.copyOf(groupNdvs);
    }

    long rowCount() {
      return rowCount;
    }

    /** NDV by field id. */
    Map<Integer, Long> ndvs() {
      return ndvs;
    }

    /** Counts, lengths and bounds by field id; only for files with a Cadence blob. */
    Map<Integer, CadenceColumnStats> counts() {
      return counts;
    }

    /** Distinct value tuples of each column group, by the group's field ids in its order. */
    Map<List<Integer>, Long> groupNdvs() {
      return groupNdvs;
    }
  }

  /**
   * The compact theta sketch of a column (one field id) or a column group (its field ids in its
   * order) from a statistics file, or null if the file has none. Reads the blob on first use.
   */
  static byte[] loadSketch(Table table, StatisticsFile file, List<Integer> fieldIds) {
    boolean hasCadenceBlob = cadenceBlob(file).isPresent();
    Optional<BlobMetadata> wanted =
        file.blobMetadata().stream()
            .filter(blob -> blob.fields().equals(fieldIds))
            .filter(blob -> isThetaBlob(blob) || (hasCadenceBlob && isGroupBlob(blob)))
            .findFirst();
    if (wanted.isEmpty()) {
      return null;
    }

    return SKETCHES.get(
        cacheKey(file) + "|" + fieldIds,
        key -> {
          List<Pair<BlobMetadata, ByteBuffer>> blobs =
              readBlobs(table, file, ImmutableList.of(wanted.get()));
          return blobs.isEmpty() ? null : toBytes(blobs.get(0).second());
        });
  }

  private static Summary readSummary(Table table, Snapshot snapshot, StatisticsFile file) {
    Map<Integer, Long> ndvs = Maps.newHashMap();
    Map<Integer, CadenceColumnStats> counts = Maps.newHashMap();
    Map<List<Integer>, Long> groupNdvs = Maps.newHashMap();
    long rowCount = totalRecords(snapshot);
    Optional<BlobMetadata> cadence = cadenceBlob(file);
    for (BlobMetadata blob : file.blobMetadata()) {
      String ndv = blob.properties().get(NDV_PROPERTY);
      if (isThetaBlob(blob) && ndv != null) {
        ndvs.put(blob.fields().get(0), Long.parseLong(ndv));
      } else if (cadence.isPresent() && isGroupBlob(blob) && ndv != null) {
        groupNdvs.put(ImmutableList.copyOf(blob.fields()), Long.parseLong(ndv));
      }
    }

    if (cadence.isPresent()) {
      rowCount = Long.parseLong(cadence.get().properties().get(ROW_COUNT_PROPERTY));
      for (Pair<BlobMetadata, ByteBuffer> blob :
          readBlobs(table, file, ImmutableList.of(cadence.get()))) {
        parseCounts(new String(toBytes(blob.second()), StandardCharsets.UTF_8))
            .forEach(column -> counts.put(column.fieldId(), column));
      }
    }

    return new Summary(Math.max(rowCount, 0L), ndvs, counts, groupNdvs);
  }

  private static CadenceTableStats readForMerge(
      Table table, Snapshot snapshot, StatisticsFile file) {
    Map<Integer, byte[]> sketches = Maps.newHashMap();
    Map<Integer, CadenceColumnStats> counted = Maps.newHashMap();
    Map<List<Integer>, byte[]> groups = Maps.newHashMap();
    long rowCount = totalRecords(snapshot);
    boolean hasCadenceBlob = cadenceBlob(file).isPresent();
    List<BlobMetadata> toRead = Lists.newArrayList();
    for (BlobMetadata blob : file.blobMetadata()) {
      if (isThetaBlob(blob) || (hasCadenceBlob && isGroupBlob(blob))) {
        toRead.add(blob);
      } else if (CADENCE_BLOB_TYPE.equals(blob.type())) {
        toRead.add(blob);
        rowCount = Long.parseLong(blob.properties().get(ROW_COUNT_PROPERTY));
      }
    }

    for (Pair<BlobMetadata, ByteBuffer> blob : readBlobs(table, file, toRead)) {
      byte[] payload = toBytes(blob.second());
      if (isThetaBlob(blob.first())) {
        sketches.put(blob.first().fields().get(0), payload);
      } else if (isGroupBlob(blob.first())) {
        groups.put(ImmutableList.copyOf(blob.first().fields()), payload);
      } else {
        parseCounts(new String(payload, StandardCharsets.UTF_8))
            .forEach(column -> counted.put(column.fieldId(), column));
      }
    }

    Map<Integer, CadenceColumnStats> columns = Maps.newHashMap();
    counted.forEach((id, column) -> columns.put(id, column.withSketch(sketches.get(id))));
    sketches.forEach(
        (id, sketch) -> columns.putIfAbsent(id, CadenceColumnStats.sketchOnly(id, sketch)));
    return new CadenceTableStats(Math.max(rowCount, 0L), columns, groups);
  }

  private static boolean isGroupBlob(BlobMetadata blob) {
    return GROUP_BLOB_TYPE.equals(blob.type()) && blob.fields().size() > 1;
  }

  private static boolean isThetaBlob(BlobMetadata blob) {
    return StandardBlobTypes.APACHE_DATASKETCHES_THETA_V1.equals(blob.type())
        && blob.fields().size() == 1;
  }

  private static Optional<BlobMetadata> cadenceBlob(StatisticsFile file) {
    return file.blobMetadata().stream()
        .filter(blob -> CADENCE_BLOB_TYPE.equals(blob.type()))
        .findFirst();
  }

  private static List<Pair<BlobMetadata, ByteBuffer>> readBlobs(
      Table table, StatisticsFile file, List<BlobMetadata> blobs) {
    try (PuffinReader reader =
        Puffin.read(table.io().newInputFile(file.path()))
            .withFileSize(file.fileSizeInBytes())
            .withFooterSize(file.fileFooterSizeInBytes())
            .build()) {
      // Match the file's own blob metadata: offsets and lengths live there, not in the table's.
      List<org.apache.iceberg.puffin.BlobMetadata> wanted =
          reader.fileMetadata().blobs().stream()
              .filter(
                  blob ->
                      blobs.stream()
                          .anyMatch(
                              want ->
                                  want.type().equals(blob.type())
                                      && want.fields().equals(blob.inputFields())))
              .collect(Collectors.toList());
      List<Pair<BlobMetadata, ByteBuffer>> result = Lists.newArrayList();
      for (Pair<org.apache.iceberg.puffin.BlobMetadata, ByteBuffer> blob : reader.readAll(wanted)) {
        result.add(Pair.of(GenericBlobMetadata.from(blob.first()), blob.second()));
      }

      return result;
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static byte[] toBytes(ByteBuffer buffer) {
    byte[] bytes = new byte[buffer.remaining()];
    buffer.duplicate().get(bytes);
    return bytes;
  }

  /**
   * Writes the statistics of a snapshot to a new statistics file in the table's metadata directory.
   * Returns null if there is nothing to write.
   */
  static StatisticsFile write(
      Table table,
      Snapshot snapshot,
      CadenceTableStats stats,
      String writeOp,
      Long baseSnapshotId,
      long replacedRows,
      String createdBy) {
    List<CadenceColumnStats> columns =
        stats.columns().values().stream()
            .sorted(Comparator.comparingInt(CadenceColumnStats::fieldId))
            .collect(Collectors.toList());
    List<List<Integer>> groups =
        stats.groups().keySet().stream()
            .sorted(Comparator.comparing(List<Integer>::toString))
            .collect(Collectors.toList());
    if (columns.isEmpty() && groups.isEmpty()) {
      return null;
    }

    String location =
        ((HasTableOperations) table)
            .operations()
            .metadataFileLocation(
                String.format("%s-%s.stats", snapshot.snapshotId(), UUID.randomUUID()));
    OutputFile outputFile = table.io().newOutputFile(location);
    try (PuffinWriter writer = Puffin.write(outputFile).createdBy(createdBy).build()) {
      for (CadenceColumnStats column : columns) {
        if (column.sketch() != null) {
          writer.add(
              new Blob(
                  StandardBlobTypes.APACHE_DATASKETCHES_THETA_V1,
                  ImmutableList.of(column.fieldId()),
                  snapshot.snapshotId(),
                  snapshot.sequenceNumber(),
                  ByteBuffer.wrap(column.sketch()),
                  PuffinCompressionCodec.ZSTD,
                  ImmutableMap.of(
                      NDV_PROPERTY, String.valueOf(CadenceStatsMerger.estimate(column.sketch())))));
        }
      }

      for (List<Integer> group : groups) {
        byte[] sketch = stats.groups().get(group);
        writer.add(
            new Blob(
                GROUP_BLOB_TYPE,
                group,
                snapshot.snapshotId(),
                snapshot.sequenceNumber(),
                ByteBuffer.wrap(sketch),
                PuffinCompressionCodec.ZSTD,
                ImmutableMap.of(
                    NDV_PROPERTY, String.valueOf(CadenceStatsMerger.estimate(sketch)))));
      }

      writer.add(
          new Blob(
              CADENCE_BLOB_TYPE,
              columns.stream().map(CadenceColumnStats::fieldId).collect(Collectors.toList()),
              snapshot.snapshotId(),
              snapshot.sequenceNumber(),
              ByteBuffer.wrap(toJson(columns).getBytes(StandardCharsets.UTF_8)),
              PuffinCompressionCodec.ZSTD,
              ImmutableMap.of(
                  ROW_COUNT_PROPERTY,
                  String.valueOf(stats.rowCount()),
                  WRITE_OP_PROPERTY,
                  writeOp,
                  BASE_SNAPSHOT_PROPERTY,
                  baseSnapshotId == null ? NO_BASE : String.valueOf(baseSnapshotId),
                  REPLACED_ROWS_PROPERTY,
                  String.valueOf(replacedRows))));
      writer.finish();
      return new GenericStatisticsFile(
          snapshot.snapshotId(),
          outputFile.location(),
          writer.fileSize(),
          writer.footerSize(),
          GenericBlobMetadata.from(writer.writtenBlobsMetadata()));
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  private static String toJson(List<CadenceColumnStats> columns) {
    Base64.Encoder base64 = Base64.getEncoder();
    return JsonUtil.generate(
        gen -> {
          gen.writeStartObject();
          gen.writeNumberField("version", 1);
          gen.writeArrayFieldStart("columns");
          for (CadenceColumnStats column : columns) {
            if (column.hasCounts()) {
              gen.writeStartObject();
              gen.writeNumberField("field-id", column.fieldId());
              gen.writeNumberField("null-count", column.nullCount());
              gen.writeNumberField("non-null-count", column.nonNullCount());
              gen.writeNumberField("sum-len", column.sumLen());
              gen.writeNumberField("max-len", column.maxLen());
              if (column.lower() != null) {
                gen.writeStringField("lower", base64.encodeToString(column.lower()));
                gen.writeStringField("upper", base64.encodeToString(column.upper()));
              }
              gen.writeEndObject();
            }
          }
          gen.writeEndArray();
          gen.writeEndObject();
        },
        false);
  }

  private static List<CadenceColumnStats> parseCounts(String json) {
    Base64.Decoder base64 = Base64.getDecoder();
    return JsonUtil.parse(
        json,
        node -> {
          List<CadenceColumnStats> columns = Lists.newArrayList();
          for (JsonNode column : JsonUtil.get("columns", node)) {
            String lower = JsonUtil.getStringOrNull("lower", column);
            String upper = JsonUtil.getStringOrNull("upper", column);
            columns.add(
                new CadenceColumnStats(
                    JsonUtil.getInt("field-id", column),
                    true,
                    JsonUtil.getLong("null-count", column),
                    JsonUtil.getLong("non-null-count", column),
                    JsonUtil.getLong("sum-len", column),
                    JsonUtil.getLong("max-len", column),
                    lower == null ? null : base64.decode(lower),
                    upper == null ? null : base64.decode(upper),
                    null));
          }

          return columns;
        });
  }
}
