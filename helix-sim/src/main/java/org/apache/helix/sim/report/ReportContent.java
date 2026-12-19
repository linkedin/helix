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

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * The content of a report as plain data (sections of rows), rendered as Markdown or HTML. Keeping
 * one model means both formats always show the same numbers.
 */
public class ReportContent {
  /** A table: header and rows of cells. */
  public static class Table {
    public final List<String> header = new ArrayList<>();
    public final List<List<String>> rows = new ArrayList<>();
    /** Optional per-column kind used for colouring: skew, util, verdict or null. */
    public final List<String> kinds = new ArrayList<>();
    /** Optional per-column hover text (HTML), such as the raw stat name behind a plain header. */
    public final List<String> hints = new ArrayList<>();
    /** A row to highlight, or -1. */
    public int highlight = -1;

    public Table(String... columns) {
      for (String column : columns) {
        header.add(column);
        kinds.add(null);
        hints.add(null);
      }
    }

    public Table hint(int column, String hint) {
      hints.set(column, hint);
      return this;
    }

    public Table kind(int column, String kind) {
      kinds.set(column, kind);
      return this;
    }

    public void row(List<String> cells) {
      rows.add(cells);
    }
  }

  /** A section: a title, paragraphs and bullet lists, tables, and charts (HTML only). */
  public static class Section {
    public final String title;
    public final List<Object> blocks = new ArrayList<>();

    public Section(String title) {
      this.title = title;
    }

    public Section text(String text) {
      blocks.add(text);
      return this;
    }

    public Section bullets(List<String> items) {
      blocks.add(new Bullets(items));
      return this;
    }

    public Section table(Table table) {
      blocks.add(table);
      return this;
    }

    public Section chart(Chart chart) {
      blocks.add(chart);
      return this;
    }
  }

  public static class Bullets {
    public final List<String> items;

    Bullets(List<String> items) {
      this.items = items;
    }
  }

  /** A line or bar chart; rendered only in HTML. */
  public static class Chart {
    public String title;
    public String type = "line";
    public String yLabel;
    /** series name -> points (x, y). */
    public Map<String, List<double[]>> series = new LinkedHashMap<>();
    /** x positions to mark (event rounds). */
    public List<Double> markers = new ArrayList<>();
    /** Optional reference line, for example 1.0 for perfectly even. */
    public Double reference;
    /** Label of the x axis of a line chart. */
    public String xLabel = "round";
  }

  /** One key number of the summary: a plain label, the value, a line of context and a status. */
  public static class Tile {
    public String label;
    public String value;
    public String detail;
    /** ok, warn, bad or info. */
    public String status = "info";
    /** The raw stats behind the tile, for hover text and summary.json. */
    public Map<String, Object> stats = new LinkedHashMap<>();

    public Tile() {
    }

    Tile(String label, String value, String detail, String status) {
      this.label = label;
      this.value = value;
      this.detail = detail;
      this.status = status;
    }
  }

  /** The summary at the top of a report, written for people who run a service on Helix. */
  public static class Summary {
    /** events, replay, compare or scale-down. */
    public String type;
    /** ok, warn or bad. */
    public String status;
    public String badge;
    public List<String> answer = new ArrayList<>();
    public List<Tile> tiles = new ArrayList<>();
    public Table compared;
    public String comparedNote;
    public List<String> caveats = new ArrayList<>();
  }

  public String title;
  public String subtitle;
  /** Shown first; the sections follow as details. */
  public Summary summary;
  public final List<Section> sections = new ArrayList<>();
  /** Other files the report writes into the run folder: name to content. */
  public final Map<String, String> files = new LinkedHashMap<>();

  public Section section(String title) {
    Section section = new Section(title);
    sections.add(section);
    return section;
  }

  public static String number(Object value) {
    if (value == null) {
      return "";
    }
    if (value instanceof Double || value instanceof Float) {
      double d = ((Number) value).doubleValue();
      if (Double.isNaN(d)) {
        return "";
      }
      if (Math.abs(d) >= 1000) {
        return String.format(Locale.ROOT, "%,.0f", d);
      }
      String text = String.format(Locale.ROOT, "%.3f", d);
      return text.contains(".") ? text.replaceAll("0+$", "").replaceAll("\\.$", "") : text;
    }
    if (value instanceof Number) {
      long l = ((Number) value).longValue();
      return Math.abs(l) >= 10000 ? String.format(Locale.ROOT, "%,d", l) : String.valueOf(l);
    }
    return value.toString();
  }
}
