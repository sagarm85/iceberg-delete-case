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
package org.apache.iceberg.connect.channel;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.time.OffsetDateTime;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileMetadata;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.connect.IcebergSinkConfig;
import org.apache.iceberg.connect.events.DataComplete;
import org.apache.iceberg.connect.events.DataWritten;
import org.apache.iceberg.connect.events.Event;
import org.apache.iceberg.connect.events.Payload;
import org.apache.iceberg.connect.events.TableReference;
import org.apache.iceberg.connect.events.TopicPartitionOffset;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.Pair;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

public class TestCommitState {
  @Test
  public void testIsCommitReady() {
    TopicPartitionOffset tp = mock(TopicPartitionOffset.class);

    CommitState commitState = new CommitState(mock(IcebergSinkConfig.class));
    commitState.startNewCommit();

    DataComplete payload1 = mock(DataComplete.class);
    when(payload1.commitId()).thenReturn(commitState.currentCommitId());
    when(payload1.assignments()).thenReturn(ImmutableList.of(tp, tp));

    DataComplete payload2 = mock(DataComplete.class);
    when(payload2.commitId()).thenReturn(commitState.currentCommitId());
    when(payload2.assignments()).thenReturn(ImmutableList.of(tp));

    DataComplete payload3 = mock(DataComplete.class);
    when(payload3.commitId()).thenReturn(UUID.randomUUID());
    when(payload3.assignments()).thenReturn(ImmutableList.of(tp));

    commitState.addReady(wrapInEnvelope(payload1));
    commitState.addReady(wrapInEnvelope(payload2));
    commitState.addReady(wrapInEnvelope(payload3));

    assertThat(commitState.isCommitReady(3)).isTrue();
    assertThat(commitState.isCommitReady(4)).isFalse();
  }

  @Test
  public void testGetValidThroughTs() {
    DataComplete payload1 = mock(DataComplete.class);
    TopicPartitionOffset tp1 = mock(TopicPartitionOffset.class);
    OffsetDateTime ts1 = EventTestUtil.now();
    when(tp1.timestamp()).thenReturn(ts1);

    TopicPartitionOffset tp2 = mock(TopicPartitionOffset.class);
    OffsetDateTime ts2 = ts1.plusSeconds(1);
    when(tp2.timestamp()).thenReturn(ts2);
    when(payload1.assignments()).thenReturn(ImmutableList.of(tp1, tp2));

    DataComplete payload2 = mock(DataComplete.class);
    TopicPartitionOffset tp3 = mock(TopicPartitionOffset.class);
    OffsetDateTime ts3 = ts1.plusSeconds(2);
    when(tp3.timestamp()).thenReturn(ts3);
    when(payload2.assignments()).thenReturn(ImmutableList.of(tp3));

    CommitState commitState = new CommitState(mock(IcebergSinkConfig.class));
    commitState.startNewCommit();

    commitState.addReady(wrapInEnvelope(payload1));
    commitState.addReady(wrapInEnvelope(payload2));

    assertThat(commitState.validThroughTs(false)).isEqualTo(ts1);
    assertThat(commitState.validThroughTs(true)).isNull();

    // null timestamp for one, so should not set a valid-through timestamp
    DataComplete payload3 = mock(DataComplete.class);
    TopicPartitionOffset tp4 = mock(TopicPartitionOffset.class);
    when(tp4.timestamp()).thenReturn(null);
    when(payload3.assignments()).thenReturn(ImmutableList.of(tp4));

    commitState.addReady(wrapInEnvelope(payload3));

    assertThat(commitState.validThroughTs(false)).isNull();
    assertThat(commitState.validThroughTs(true)).isNull();
  }

  @ParameterizedTest
  @MethodSource("envelopeListProvider")
  public void testTokenize(Pair<List<Envelope>, List<List<Envelope>>> input) {
    CommitState commitState = new CommitState(mock(IcebergSinkConfig.class));
    List<List<Envelope>> actual = commitState.tokenize(input.first());

    assertThat(actual).isEqualTo(input.second());
  }

  private static Stream<Pair<List<Envelope>, List<List<Envelope>>>> envelopeListProvider() {
    Envelope posDelete = wrapInEnvelope(ImmutableList.of(FileContent.POSITION_DELETES), 0L);
    Envelope eqDelete = wrapInEnvelope(ImmutableList.of(FileContent.EQUALITY_DELETES), 0L);
    Envelope data = wrapInEnvelope(ImmutableList.of(FileContent.DATA), 0L);
    return Stream.of(
        Pair.of(Arrays.asList(data, eqDelete), Arrays.asList(List.of(data), List.of(eqDelete))),
        Pair.of(
            Arrays.asList(posDelete, eqDelete, posDelete),
            Arrays.asList(List.of(posDelete), List.of(eqDelete), List.of(posDelete))),
        Pair.of(
            Arrays.asList(posDelete, posDelete, posDelete),
            List.of(Arrays.asList(posDelete, posDelete, posDelete))),
        Pair.of(
            Arrays.asList(posDelete, eqDelete, posDelete, eqDelete),
            Arrays.asList(
                List.of(posDelete), List.of(eqDelete), List.of(posDelete), List.of(eqDelete))),
        Pair.of(
            Arrays.asList(eqDelete, eqDelete, eqDelete, posDelete),
            Arrays.asList(
                List.of(eqDelete), List.of(eqDelete), List.of(eqDelete), List.of(posDelete))),
        Pair.of(
            Arrays.asList(posDelete, eqDelete, eqDelete, eqDelete),
            Arrays.asList(
                List.of(posDelete), List.of(eqDelete), List.of(eqDelete), List.of(eqDelete))));
  }

  private static Envelope wrapInEnvelope(List<FileContent> fileContents, Long offset) {
    final UUID payLoadCommitId = UUID.fromString("4142add7-7c92-4bbe-b864-21ce8ac4bf53");
    final TableReference tableReference =
        new TableReference("catalog", ImmutableList.of("db"), "tbl");
    final String groupId = "some-group";

    List<DeleteFile> deleteFiles = Lists.newLinkedList();
    List<DataFile> dataFiles = Lists.newLinkedList();

    Map<FileContent, List<FileContent>> fileMap =
        fileContents.stream().collect(Collectors.groupingBy(f -> f));

    fileMap
        .getOrDefault(FileContent.DATA, ImmutableList.of())
        .forEach(
            x ->
                dataFiles.add(
                    DataFiles.builder(PartitionSpec.unpartitioned())
                        .withPath("data.parquet")
                        .withFormat(FileFormat.PARQUET)
                        .withFileSizeInBytes(100L)
                        .withRecordCount(5)
                        .build()));

    fileMap
        .getOrDefault(FileContent.EQUALITY_DELETES, ImmutableList.of())
        .forEach(
            x ->
                deleteFiles.add(
                    FileMetadata.deleteFileBuilder(PartitionSpec.unpartitioned())
                        .ofEqualityDeletes(1)
                        .withPath("delete.parquet")
                        .withFileSizeInBytes(10)
                        .withRecordCount(1)
                        .build()));

    fileMap
        .getOrDefault(FileContent.POSITION_DELETES, ImmutableList.of())
        .forEach(
            x ->
                deleteFiles.add(
                    FileMetadata.deleteFileBuilder(PartitionSpec.unpartitioned())
                        .ofPositionDeletes()
                        .withPath("delete.parquet")
                        .withFileSizeInBytes(10)
                        .withRecordCount(1)
                        .build()));

    return new Envelope(
        new Event(
            groupId,
            new DataWritten(
                Types.StructType.of(), payLoadCommitId, tableReference, dataFiles, deleteFiles)),
        0,
        offset);
  }

  private Envelope wrapInEnvelope(Payload payload) {
    Event event = mock(Event.class);
    when(event.payload()).thenReturn(payload);
    return new Envelope(event, 0, 0);
  }
}
