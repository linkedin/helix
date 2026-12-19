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

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** Renders report content as Markdown. Charts are HTML-only and are listed by title. */
public final class MarkdownReport {
  private MarkdownReport() {
  }

  public static String render(ReportContent report) {
    StringBuilder out = new StringBuilder();
    out.append("# ").append(report.title).append("\n\n");
    if (report.subtitle != null) {
      out.append(report.subtitle).append("\n\n");
    }
    ReportContent.Summary summary = report.summary;
    if (summary != null) {
      summary(out, summary);
      out.append("## Details\n\n");
    }
    String heading = summary != null ? "### " : "## ";
    for (ReportContent.Section section : report.sections) {
      out.append(heading).append(section.title).append("\n\n");
      boolean chartNote = false;
      for (Object block : section.blocks) {
        if (block instanceof String) {
          out.append(block).append("\n\n");
        } else if (block instanceof ReportContent.Bullets) {
          for (String item : ((ReportContent.Bullets) block).items) {
            out.append("- ").append(item).append('\n');
          }
          out.append('\n');
        } else if (block instanceof ReportContent.Table) {
          table(out, (ReportContent.Table) block);
        } else if (block instanceof ReportContent.Chart && !chartNote) {
          out.append("_Charts are in report.html._\n\n");
          chartNote = true;
        }
      }
    }
    return out.toString();
  }

  private static final Map<String, String> DOTS = new HashMap<>();

  static {
    DOTS.put("ok", "\uD83D\uDFE2");
    DOTS.put("warn", "\uD83D\uDFE1");
    DOTS.put("bad", "\uD83D\uDD34");
    DOTS.put("info", "\u26AA");
  }

  private static void summary(StringBuilder out, ReportContent.Summary summary) {
    out.append("> ").append(DOTS.getOrDefault(summary.status, "")).append(" **").append(summary.badge).append(".** ")
        .append(String.join(" ", summary.answer)).append("\n\n");
    if (!summary.tiles.isEmpty()) {
      out.append("## Key numbers\n\n");
      ReportContent.Table tiles = new ReportContent.Table("", "Key number", "Value", "Detail");
      for (ReportContent.Tile tile : summary.tiles) {
        tiles.row(Arrays.asList(DOTS.getOrDefault(tile.status, ""), tile.label, tile.value, tile.detail));
      }
      table(out, tiles);
    }
    if (summary.compared != null) {
      out.append("## Compared\n\n");
      table(out, summary.compared);
      if (summary.comparedNote != null) {
        out.append(summary.comparedNote).append("\n\n");
      }
    }
    if (!summary.caveats.isEmpty()) {
      out.append("## Good to know\n\n");
      for (String caveat : summary.caveats) {
        out.append("- ").append(caveat).append('\n');
      }
      out.append('\n');
    }
  }

  private static void table(StringBuilder out, ReportContent.Table table) {
    out.append('|');
    for (String column : table.header) {
      out.append(' ').append(escape(column)).append(" |");
    }
    out.append("\n|");
    for (int i = 0; i < table.header.size(); i++) {
      out.append(i > 0 && numericColumn(table, i) ? "--:|" : "---|");
    }
    out.append('\n');
    for (int r = 0; r < table.rows.size(); r++) {
      out.append('|');
      for (String cell : table.rows.get(r)) {
        String text = escape(cell);
        out.append(' ').append(r == table.highlight && !text.isEmpty() ? "**" + text + "**" : text).append(" |");
      }
      out.append('\n');
    }
    out.append('\n');
  }

  private static boolean numericColumn(ReportContent.Table table, int column) {
    boolean any = false;
    for (List<String> row : table.rows) {
      String cell = column < row.size() ? row.get(column) : "";
      if (cell == null || cell.isEmpty()) {
        continue;
      }
      any = true;
      if (!cell.replace(",", "").replace("+", "").matches("-?[0-9.]+%?")) {
        return false;
      }
    }
    return any;
  }

  private static String escape(String text) {
    return text == null ? "" : text.replace("|", "\\|").replace("\n", " ");
  }
}
