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
 *       properties the row count, the operation that produced the statistics and, for an append,
 *       the snapshot whose statistics it was merged onto.
 * </ul>
 *
 * <p>A file is valid for its snapshot only if its lineage still holds (see {@link #isValid}): an
 * Iceberg commit that is retried after a concurrent commit keeps its snapshot id but gets a new
 * parent, and statistics merged onto the old parent then miss the concurrent commit's rows. Files
 * without a Cadence blob (written by {@code compute_table_stats} or another engine) are trusted as
 * computed for their snapshot.
 */
final class CadenceStatsFiles {
  static final String CADENCE_BLOB_TYPE = "odp-cadence-column-stats-v1";
  static final String NDV_PROPERTY = "ndv";
  static final String ROW_COUNT_PROPERTY = "row-count";
  static final String WRITE_OP_PROPERTY = "write-op";
  static final String BASE_SNAPSHOT_PROPERTY = "base-snapshot-id";
  static final String APPEND = "append";
  static final String OVERWRITE = "overwrite";
  private static final String NO_BASE = "none";

  // Statistics files are immutable, so what was read from one can be kept.
  private static final Cache<String, Summary> SUMMARIES =
      Caffeine.newBuilder().maximumSize(256).build();

  private CadenceStatsFiles() {}

  /** The statistics file registered for a snapshot, if any. */
  static Optional<StatisticsFile> fileFor(Table table, Snapshot snapshot) {
    return table.statisticsFiles().stream()
        .filter(file -> file.snapshotId() == snapshot.snapshotId())
        .reduce((first, second) -> second);
  }

  /**
   * Whether a statistics file still describes its snapshot. For a Cadence file: its row count
   * matches the snapshot's total records, and an append's base is the snapshot's parent.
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

    if (APPEND.equals(props.get(WRITE_OP_PROPERTY))) {
      String parent = snapshot.parentId() == null ? NO_BASE : String.valueOf(snapshot.parentId());
      return parent.equals(props.get(BASE_SNAPSHOT_PROPERTY));
    }

    return OVERWRITE.equals(props.get(WRITE_OP_PROPERTY));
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

    Summary(long rowCount, Map<Integer, Long> ndvs, Map<Integer, CadenceColumnStats> counts) {
      this.rowCount = rowCount;
      this.ndvs = ImmutableMap.copyOf(ndvs);
      this.counts = ImmutableMap.copyOf(counts);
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
  }

  private static Summary readSummary(Table table, Snapshot snapshot, StatisticsFile file) {
    Map<Integer, Long> ndvs = Maps.newHashMap();
    Map<Integer, CadenceColumnStats> counts = Maps.newHashMap();
    long rowCount = totalRecords(snapshot);
    for (BlobMetadata blob : file.blobMetadata()) {
      String ndv = blob.properties().get(NDV_PROPERTY);
      if (isThetaBlob(blob) && ndv != null) {
        ndvs.put(blob.fields().get(0), Long.parseLong(ndv));
      }
    }

    Optional<BlobMetadata> cadence = cadenceBlob(file);
    if (cadence.isPresent()) {
      rowCount = Long.parseLong(cadence.get().properties().get(ROW_COUNT_PROPERTY));
      for (Pair<BlobMetadata, ByteBuffer> blob :
          readBlobs(table, file, ImmutableList.of(cadence.get()))) {
        parseCounts(new String(toBytes(blob.second()), StandardCharsets.UTF_8))
            .forEach(column -> counts.put(column.fieldId(), column));
      }
    }

    return new Summary(Math.max(rowCount, 0L), ndvs, counts);
  }

  private static CadenceTableStats readForMerge(
      Table table, Snapshot snapshot, StatisticsFile file) {
    Map<Integer, byte[]> sketches = Maps.newHashMap();
    Map<Integer, CadenceColumnStats> counted = Maps.newHashMap();
    long rowCount = totalRecords(snapshot);
    List<BlobMetadata> toRead = Lists.newArrayList();
    for (BlobMetadata blob : file.blobMetadata()) {
      if (isThetaBlob(blob)) {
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
      } else {
        parseCounts(new String(payload, StandardCharsets.UTF_8))
            .forEach(column -> counted.put(column.fieldId(), column));
      }
    }

    Map<Integer, CadenceColumnStats> columns = Maps.newHashMap();
    counted.forEach((id, column) -> columns.put(id, column.withSketch(sketches.get(id))));
    sketches.forEach(
        (id, sketch) -> columns.putIfAbsent(id, CadenceColumnStats.sketchOnly(id, sketch)));
    return new CadenceTableStats(Math.max(rowCount, 0L), columns);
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
      String createdBy) {
    List<CadenceColumnStats> columns =
        stats.columns().values().stream()
            .sorted(Comparator.comparingInt(CadenceColumnStats::fieldId))
            .collect(Collectors.toList());
    if (columns.isEmpty()) {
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
                  baseSnapshotId == null ? NO_BASE : String.valueOf(baseSnapshotId))));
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
