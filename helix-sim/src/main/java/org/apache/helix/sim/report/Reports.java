package org.apache.helix.sim.report;

/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.apache.helix.sim.run.RunOutput;
import org.apache.helix.sim.util.Json;

/** Renders the requested report formats for a run folder. */
public final class Reports {
  private Reports() {
  }

  /** @return the files written */
  /** Report formats: md (or markdown), html, and xlsx (rendered by the skill's script). */
  public static final List<String> FORMATS = java.util.Arrays.asList("md", "markdown", "html", "xlsx");

  /** @throws IllegalArgumentException for a format that is not one of {@link #FORMATS} */
  public static void checkFormats(List<String> formats) {
    for (String format : formats) {
      if (!FORMATS.contains(format.trim().toLowerCase())) {
        throw new IllegalArgumentException("Unknown report format '" + format + "'; use md, html or xlsx");
      }
    }
  }

  public static List<Path> render(Path runDir, List<String> formats) throws IOException {
    return render(runDir, formats, null);
  }

  /**
   * Renders the reports, and always writes summary.json (the report's summary as data) and the CSV files
   * the report refers to.
   *
   * @param capacityLimit the busiest node's utilization limit in percent, overriding the scenario's
   *          report.capacityLimit; null for the scenario's
   */
  public static List<Path> render(Path runDir, List<String> formats, Double capacityLimit) throws IOException {
    checkFormats(formats);
    RunData data = new RunData(runDir);
    ReportContent content = ReportBuilder.build(data, capacityLimit);
    Double limit = capacityLimit != null ? capacityLimit : ReportBuilder.capacityLimit(data);
    Map<String, Object> summary = SummaryBuilder.toJson(content, data, limit);
    for (Map.Entry<String, String> file : content.files.entrySet()) {
      Files.write(runDir.resolve(file.getKey()), file.getValue().getBytes(StandardCharsets.UTF_8));
    }
    List<Path> written = new ArrayList<>();
    for (String format : formats) {
      switch (format.trim().toLowerCase()) {
        case "md":
        case "markdown": {
          Path file = runDir.resolve("report.md");
          Files.write(file, MarkdownReport.render(content).getBytes(StandardCharsets.UTF_8));
          written.add(file);
          break;
        }
        case "html": {
          Path file = runDir.resolve("report.html");
          Files.write(file, HtmlReport.render(content).getBytes(StandardCharsets.UTF_8));
          written.add(file);
          break;
        }
        case "xlsx":
          // Rendered by the skill's script: skill/scripts/render_xlsx.py <run folder>.
          break;
        default:
          throw new IllegalArgumentException("Unknown report format '" + format + "'; use md, html or xlsx");
      }
    }
    @SuppressWarnings("unchecked")
    List<String> files = (List<String>) summary.get("files");
    for (Path file : written) {
      files.add(file.getFileName().toString());
    }
    Json.write(runDir.resolve(RunOutput.SUMMARY_JSON), summary);
    return written;
  }
}
