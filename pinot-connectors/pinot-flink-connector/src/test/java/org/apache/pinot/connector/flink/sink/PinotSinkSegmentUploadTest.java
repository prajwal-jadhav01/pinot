/**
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
package org.apache.pinot.connector.flink.sink;

import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;
import org.apache.commons.io.FileUtils;
import org.apache.pinot.spi.auth.AuthProvider;
import org.apache.pinot.spi.config.table.TableConfig;
import org.apache.pinot.spi.config.table.TableType;
import org.apache.pinot.spi.config.table.ingestion.BatchIngestionConfig;
import org.apache.pinot.spi.config.table.ingestion.IngestionConfig;
import org.apache.pinot.spi.ingestion.batch.BatchConfigProperties;
import org.apache.pinot.spi.ingestion.segment.uploader.SegmentUploader;
import org.apache.pinot.spi.utils.builder.TableConfigBuilder;
import org.testng.annotations.AfterMethod;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.expectThrows;


/// Tests how [PinotSink] uploads a built segment tar and cleans up the local copy.
public class PinotSinkSegmentUploadTest {
  private File _tempDir;
  private File _segmentTar;

  @BeforeMethod
  public void setUp()
      throws IOException {
    _tempDir = Files.createTempDirectory("pinot-sink-segment-upload-test").toFile();
    _segmentTar = new File(_tempDir, "myTable_0_0.tar.gz");
    assertTrue(_segmentTar.createNewFile());
  }

  @AfterMethod
  public void tearDown() {
    FileUtils.deleteQuietly(_tempDir);
  }

  @Test
  public void testDeletesSegmentTarAfterSuccessfulUpload()
      throws Exception {
    RecordingUploader uploader = new RecordingUploader(null);

    PinotSink.uploadSegment(uploader, _segmentTar.toURI(), null, true);

    assertEquals(uploader._uploadedSegment, _segmentTar.toURI());
    assertFalse(_segmentTar.exists());
  }

  @Test
  public void testKeepsSegmentTarWhenUploadFails() {
    RecordingUploader uploader = new RecordingUploader(new IOException("upload failed"));

    expectThrows(IOException.class, () -> PinotSink.uploadSegment(uploader, _segmentTar.toURI(), null, true));

    assertTrue(_segmentTar.exists());
  }

  @Test
  public void testKeepsSegmentTarWhenDeletionDisabled()
      throws Exception {
    PinotSink.uploadSegment(new RecordingUploader(null), _segmentTar.toURI(), null, false);

    assertTrue(_segmentTar.exists());
  }

  @Test
  public void testIsTarPushMode() {
    assertTrue(PinotSink.isTarPushMode(tableConfigWithBatchConfig(Map.of())));
    assertTrue(PinotSink.isTarPushMode(tableConfigWithBatchConfig(Map.of(BatchConfigProperties.PUSH_MODE, "tar"))));
    assertFalse(PinotSink.isTarPushMode(tableConfigWithBatchConfig(Map.of(BatchConfigProperties.PUSH_MODE, "uri"))));
    assertFalse(
        PinotSink.isTarPushMode(tableConfigWithBatchConfig(Map.of(BatchConfigProperties.PUSH_MODE, "metadata"))));
  }

  private static TableConfig tableConfigWithBatchConfig(Map<String, String> batchConfigMap) {
    IngestionConfig ingestionConfig = new IngestionConfig();
    ingestionConfig.setBatchIngestionConfig(new BatchIngestionConfig(List.of(batchConfigMap), "APPEND", "DAILY"));
    return new TableConfigBuilder(TableType.OFFLINE).setTableName("myTable").setIngestionConfig(ingestionConfig)
        .build();
  }

  /// Records the uploaded segment, or fails with the given exception.
  private static final class RecordingUploader implements SegmentUploader {
    @Nullable
    private final Exception _failure;
    @Nullable
    private URI _uploadedSegment;

    private RecordingUploader(@Nullable Exception failure) {
      _failure = failure;
    }

    @Override
    public void init(TableConfig tableConfig) {
    }

    @Override
    public void init(TableConfig tableConfig, Map<String, String> batchConfigOverride) {
    }

    @Override
    public void uploadSegment(URI segmentTarFile, @Nullable AuthProvider authProvider)
        throws Exception {
      if (_failure != null) {
        throw _failure;
      }
      _uploadedSegment = segmentTarFile;
    }

    @Override
    public void uploadSegmentsFromDir(URI segmentDir, @Nullable AuthProvider authProvider) {
      throw new UnsupportedOperationException();
    }
  }
}
