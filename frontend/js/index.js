    const state = {
      datasetId: null,
      datasetState: null,
      schema: {},
      lastChartUrl: null,
      lastChartFile: null,
      lastChartMime: null,
      lastChartRequest: null,
      lastSuggestedTitle: ""
    };
    const ids = {
      fileInput: document.getElementById("fileInput"),
      uploadButton: document.getElementById("uploadButton"),
      selectedColumns: document.getElementById("selectedColumns"),
      filterColumn: document.getElementById("filterColumn"),
      filterOperator: document.getElementById("filterOperator"),
      filterValue: document.getElementById("filterValue"),
      groupBy: document.getElementById("groupBy"),
      aggregationColumn: document.getElementById("aggregationColumn"),
      aggregationType: document.getElementById("aggregationType"),
      refreshTransform: document.getElementById("refreshTransform"),
      derivedName: document.getElementById("derivedName"),
      derivedLeft: document.getElementById("derivedLeft"),
      derivedOperation: document.getElementById("derivedOperation"),
      derivedRight: document.getElementById("derivedRight"),
      derivedLiteral: document.getElementById("derivedLiteral"),
      chartType: document.getElementById("chartType"),
      chartFormat: document.getElementById("chartFormat"),
      xColumn: document.getElementById("xColumn"),
      yColumn: document.getElementById("yColumn"),
      chartTitle: document.getElementById("chartTitle"),
      renderChart: document.getElementById("renderChart"),
      exportCsv: document.getElementById("exportCsv"),
      exportXlsx: document.getElementById("exportXlsx"),
      exportReport: document.getElementById("exportReport"),
      status: document.getElementById("status"),
      recommendationText: document.getElementById("recommendationText"),
      schemaBody: document.getElementById("schemaBody"),
      previewMeta: document.getElementById("previewMeta"),
      previewHead: document.getElementById("previewHead"),
      previewBody: document.getElementById("previewBody"),
      analysisText: document.getElementById("analysisText"),
      chartFrame: document.getElementById("chartFrame"),
      chartActions: document.getElementById("chartActions"),
      downloadChart: document.getElementById("downloadChart")
    };

    function setStatus(message) { ids.status.textContent = message; }

    function setRecommendation(message) {
      ids.recommendationText.textContent = message;
    }

    function escapeHtml(value) {
      return String(value)
        .replaceAll("&", "&amp;")
        .replaceAll("<", "&lt;")
        .replaceAll(">", "&gt;")
        .replaceAll('"', "&quot;")
        .replaceAll("'", "&#39;");
    }

    function formatNumber(value, digits = 2) {
      const numericValue = Number(value);
      if (value === null || value === undefined || value === "") return "n/a";
      if (!Number.isFinite(numericValue)) return String(value);
      return numericValue.toLocaleString(undefined, { maximumFractionDigits: digits });
    }

    function truncateValue(value, limit = 46) {
      const compact = String(value ?? "-").replace(/\s+/g, " ").trim();
      if (compact.length <= limit) return compact || "-";
      return `${compact.slice(0, limit - 3)}...`;
    }

    function setChartDownloadState(enabled) {
      ids.chartActions.hidden = !enabled;
    }

    function buildSuggestedTitle() {
      if (!ids.chartType.value || !ids.xColumn.value) return "";
      return `${ids.chartType.value.charAt(0).toUpperCase() + ids.chartType.value.slice(1)} of ${ids.xColumn.value}`;
    }

    function syncSuggestedTitle(force = false) {
      const suggestedTitle = buildSuggestedTitle();
      if (!suggestedTitle) return;
      if (force || !ids.chartTitle.value || ids.chartTitle.value === state.lastSuggestedTitle) {
        ids.chartTitle.value = suggestedTitle;
      }
      state.lastSuggestedTitle = suggestedTitle;
    }

    function populateSelect(select, columns, includeEmpty = true) {
      const previous = select.value;
      select.innerHTML = includeEmpty ? '<option value="">None</option>' : "";
      columns.forEach((column) => {
        const option = document.createElement("option");
        option.value = column;
        option.textContent = column;
        select.appendChild(option);
      });
      if (columns.includes(previous)) select.value = previous;
    }

    function populateMultiSelect(select, columns) {
      const previous = new Set(Array.from(select.selectedOptions).map((option) => option.value));
      select.innerHTML = "";
      columns.forEach((column) => {
        const option = document.createElement("option");
        option.value = column;
        option.textContent = column;
        option.selected = previous.has(column);
        select.appendChild(option);
      });
    }

    function renderSchema(schema) {
      ids.schemaBody.innerHTML = "";
      Object.entries(schema).forEach(([column, meta]) => {
        const row = document.createElement("tr");
        const warnings = (meta.warnings || []).join(" ");
        row.innerHTML = `
          <td title="${escapeHtml(column)}">${column}</td>
          <td>${meta.type}</td>
          <td>${meta.role || "-"}</td>
          <td>${meta.missing}</td>
          <td>${meta.unique}</td>
          <td title="${escapeHtml(warnings || meta.aggregation_hint || "")}">${meta.aggregation_hint || "-"}</td>
          <td>${(meta.allowed_charts || []).join(", ") || "none"}</td>
        `;
        ids.schemaBody.appendChild(row);
      });
    }

    function getColumnsForTypes(schema, types) {
      return Object.entries(schema)
        .filter(([, meta]) => types.includes(meta.type))
        .map(([name]) => name);
    }

    function getColumnsForRoles(schema, roles, allowedTypes = []) {
      return Object.entries(schema)
        .filter(([, meta]) => roles.includes(meta.role) && (!allowedTypes.length || allowedTypes.includes(meta.type)))
        .map(([name]) => name);
    }

    function uniqueColumns(columns) {
      return [...new Set(columns)];
    }

    function getChartCompatibility(chartType, schema) {
      const identifierLike = new Set(getColumnsForRoles(schema, ["identifier"]));
      const categorical = uniqueColumns(
        getColumnsForRoles(schema, ["category", "geography"], ["categorical", "text"])
          .concat(getColumnsForTypes(schema, ["categorical", "text"]).filter((name) => !identifierLike.has(name)))
      );
      const datetime = getColumnsForTypes(schema, ["datetime"]);
      const numeric = Object.entries(schema)
        .filter(([, meta]) => meta.type === "numeric" && !["identifier", "constant"].includes(meta.role))
        .map(([name]) => name);
      const rates = getColumnsForRoles(schema, ["rate"], ["numeric"]);
      const counts = getColumnsForRoles(schema, ["count"], ["numeric"]);
      const measures = getColumnsForRoles(schema, ["measure"], ["numeric"]);
      const allColumns = Object.entries(schema)
        .filter(([, meta]) => meta.role !== "identifier")
        .map(([name]) => name);
      const preferredNumeric = uniqueColumns(counts.concat(rates).concat(measures).concat(numeric));

      switch (chartType) {
        case "histogram":
        case "box":
          return {
            xColumns: uniqueColumns(rates.concat(measures).concat(counts).concat(numeric)),
            yColumns: [],
            yOptional: true,
            hint: numeric.length
              ? `This ${chartType} chart needs one numeric measure, rate, or count column.`
              : `No numeric columns are available for a ${chartType} chart.`
          };
        case "scatter":
          return {
            xColumns: numeric,
            yColumns: numeric,
            yOptional: false,
            hint: numeric.length >= 2
              ? "Scatter plots need two numeric columns."
              : "You need at least two numeric columns for a scatter plot."
          };
        case "line":
          return {
            xColumns: datetime,
            yColumns: numeric,
            yOptional: false,
            hint: datetime.length && numeric.length
              ? "Line charts need a date/time column on X and a numeric column on Y."
              : "You need one datetime column and one numeric column for a line chart."
          };
        case "pie":
          return {
            xColumns: categorical,
            yColumns: preferredNumeric,
            yOptional: true,
            hint: categorical.length
              ? "Pie charts work best with a few categories and a meaningful part-to-whole measure. Geography fields often need filtering first."
              : "You need a categorical column for a pie chart."
          };
        case "bar":
        default:
          return {
            xColumns: categorical.length ? categorical.concat(datetime) : allColumns,
            yColumns: preferredNumeric,
            yOptional: true,
            hint: "Bar charts work best with a category, geography, or time field on X and a count, rate, or measure on Y."
          };
      }
    }

    function syncChartControls(force = false) {
      if (!Object.keys(state.schema).length) return;
      const compatibility = getChartCompatibility(ids.chartType.value, state.schema);
      const previousX = ids.xColumn.value;
      const previousY = ids.yColumn.value;

      populateSelect(ids.xColumn, compatibility.xColumns, false);
      populateSelect(ids.yColumn, compatibility.yColumns, compatibility.yOptional);

      if (!compatibility.xColumns.includes(previousX)) {
        ids.xColumn.value = compatibility.xColumns[0] || "";
      }

      if (compatibility.yOptional) {
        if (compatibility.yColumns.includes(previousY)) {
          ids.yColumn.value = previousY;
        } else {
          ids.yColumn.value = "";
        }
      } else if (!compatibility.yColumns.includes(previousY)) {
        const fallbackY = compatibility.yColumns.find((column) => column !== ids.xColumn.value) || compatibility.yColumns[0] || "";
        ids.yColumn.value = fallbackY;
      }

      if (!compatibility.yOptional && ids.yColumn.value === ids.xColumn.value) {
        ids.yColumn.value = compatibility.yColumns.find((column) => column !== ids.xColumn.value) || "";
      }

      syncSuggestedTitle(force);
      setRecommendation(compatibility.hint);
    }

    function ensureChartSelectionValid() {
      if (!Object.keys(state.schema).length) return false;
      syncChartControls();
      const compatibility = getChartCompatibility(ids.chartType.value, state.schema);
      const hasValidX = compatibility.xColumns.includes(ids.xColumn.value);
      const hasValidY = compatibility.yOptional || compatibility.yColumns.includes(ids.yColumn.value);

      if (!hasValidX || !hasValidY) {
        setStatus(`The selected ${ids.chartType.value} chart needs compatible columns. The controls were updated to the nearest valid options.`);
        return false;
      }

      return true;
    }

    function recommendChartConfig(schema) {
      const entries = Object.entries(schema);
      const numeric = entries
        .filter(([, meta]) => meta.type === "numeric" && !["identifier", "constant"].includes(meta.role))
        .map(([name]) => name);
      const countColumns = getColumnsForRoles(schema, ["count"], ["numeric"]);
      const rateColumns = getColumnsForRoles(schema, ["rate"], ["numeric"]);
      const measureColumns = getColumnsForRoles(schema, ["measure"], ["numeric"]);
      const categorical = uniqueColumns(
        getColumnsForRoles(schema, ["geography", "category"], ["categorical", "text"])
          .concat(entries.filter(([, meta]) => ["categorical", "text"].includes(meta.type) && meta.role !== "identifier").map(([name]) => name))
      );
      const datetime = entries.filter(([, meta]) => meta.type === "datetime" || meta.role === "time").map(([name]) => name);
      const primaryMeasure = countColumns[0] || rateColumns[0] || measureColumns[0] || numeric[0];

      if (datetime.length && primaryMeasure) {
        return {
          chartType: "line",
          xColumn: datetime[0],
          yColumn: primaryMeasure,
          message: `Suggested chart: line chart using ${datetime[0]} over ${primaryMeasure}.`
        };
      }

      if (categorical.length && primaryMeasure) {
        const xMeta = schema[categorical[0]];
        return {
          chartType: "bar",
          xColumn: categorical[0],
          yColumn: primaryMeasure,
          message: xMeta?.role === "geography"
            ? `Suggested chart: bar chart comparing ${primaryMeasure} across ${categorical[0]}. Pie charts may need top-N filtering first.`
            : `Suggested chart: bar chart using ${categorical[0]} and ${primaryMeasure}.`
        };
      }

      if (numeric.length >= 2) {
        return {
          chartType: "scatter",
          xColumn: numeric[0],
          yColumn: numeric[1],
          message: `Suggested chart: scatter plot using ${numeric[0]} and ${numeric[1]}.`
        };
      }

      if (numeric.length) {
        return {
          chartType: "histogram",
          xColumn: rateColumns[0] || measureColumns[0] || countColumns[0] || numeric[0],
          yColumn: "",
          message: `Suggested chart: histogram of ${rateColumns[0] || measureColumns[0] || countColumns[0] || numeric[0]}.`
        };
      }

      if (categorical.length) {
        return {
          chartType: "bar",
          xColumn: categorical[0],
          yColumn: "",
          message: `Suggested chart: bar chart of ${categorical[0]}.`
        };
      }

      return {
        chartType: "bar",
        xColumn: entries[0]?.[0] || "",
        yColumn: "",
        message: "Upload a dataset to get a chart suggestion."
      };
    }

    function applyRecommendedChart(schema) {
      const recommendation = recommendChartConfig(schema);
      if (recommendation.chartType) ids.chartType.value = recommendation.chartType;
      syncChartControls(true);
      if (recommendation.xColumn && Array.from(ids.xColumn.options).some((option) => option.value === recommendation.xColumn)) {
        ids.xColumn.value = recommendation.xColumn;
      }
      if (
        recommendation.yColumn !== undefined &&
        Array.from(ids.yColumn.options).some((option) => option.value === recommendation.yColumn)
      ) {
        ids.yColumn.value = recommendation.yColumn;
      }
      syncSuggestedTitle(true);
      setRecommendation(recommendation.message);
    }

    function renderPreview(rows) {
      ids.previewHead.innerHTML = "";
      ids.previewBody.innerHTML = "";
      if (!rows.length) {
        ids.previewMeta.textContent = "No rows are available in the current dataset view.";
        ids.previewBody.innerHTML = '<tr><td>No rows available.</td></tr>';
        return;
      }
      ids.previewMeta.textContent = `Showing the first ${rows.length} rows from the current processed dataset. Scroll inside the preview if your table is wide.`;
      const columns = Object.keys(rows[0]);
      const headRow = document.createElement("tr");
      columns.forEach((column) => {
        const th = document.createElement("th");
        th.textContent = column;
        headRow.appendChild(th);
      });
      ids.previewHead.appendChild(headRow);
      rows.forEach((row) => {
        const tr = document.createElement("tr");
        columns.forEach((column) => {
          const td = document.createElement("td");
          const fullValue = row[column] ?? "-";
          td.textContent = truncateValue(fullValue);
          td.title = String(fullValue);
          tr.appendChild(td);
        });
        ids.previewBody.appendChild(tr);
      });
    }

    function renderAnalysis(payload) {
      const analysis = payload.analysis || {};
      const typeCounts = analysis.type_counts || {};
      const summaryCards = [
        { label: "Rows analyzed", value: formatNumber(analysis.row_count ?? payload.shape?.rows, 0) },
        { label: "Columns analyzed", value: formatNumber(analysis.column_count ?? payload.shape?.columns, 0) },
        { label: "Numeric columns", value: formatNumber(typeCounts.numeric ?? 0, 0) },
        { label: "Categorical columns", value: formatNumber(typeCounts.categorical ?? 0, 0) }
      ];
      const insightItems = (analysis.key_insights || []).length
        ? (analysis.key_insights || []).map((item) => `<li>${escapeHtml(item)}</li>`).join("")
        : "<li>No standout insights were generated for the current dataset view.</li>";
      const relationshipRows = (analysis.top_correlations || []).slice(0, 5).map((item) => `
        <tr>
          <td>${escapeHtml(item.left)}</td>
          <td>${escapeHtml(item.right)}</td>
          <td>${escapeHtml(formatNumber(item.value, 4))}</td>
        </tr>
      `).join("");
      const groupComparison = analysis.group_comparison;
      const groupRows = groupComparison && (groupComparison.largest_mean_gaps || []).length
        ? groupComparison.largest_mean_gaps.slice(0, 5).map((item) => `
            <tr>
              <td>${escapeHtml(item.metric)}</td>
              <td>${escapeHtml(item.highest_group)} (${escapeHtml(formatNumber(item.highest_mean, 4))})</td>
              <td>${escapeHtml(item.lowest_group)} (${escapeHtml(formatNumber(item.lowest_mean, 4))})</td>
              <td>${escapeHtml(formatNumber(item.difference, 4))}</td>
            </tr>
          `).join("")
        : "";
      const numericCards = Object.entries(analysis.numeric_summary || {}).slice(0, 6).map(([field, stats]) => `
        <div class="stats-card">
          <strong>${escapeHtml(field)}</strong>
          <div class="metric-pair"><span>Mean</span><span>${escapeHtml(formatNumber(stats.mean, 4))}</span></div>
          <div class="metric-pair"><span>Median</span><span>${escapeHtml(formatNumber(stats["50%"], 4))}</span></div>
          <div class="metric-pair"><span>Min</span><span>${escapeHtml(formatNumber(stats.min, 4))}</span></div>
          <div class="metric-pair"><span>Max</span><span>${escapeHtml(formatNumber(stats.max, 4))}</span></div>
        </div>
      `).join("");
      const categoryCards = Object.entries(analysis.categorical_breakdown || {}).map(([field, values]) => `
        <div class="stats-card">
          <strong>${escapeHtml(field)}</strong>
          <div class="chip-list">
            ${Object.entries(values).slice(0, 8).map(([label, count]) => `<span class="chip">${escapeHtml(label)}: ${escapeHtml(formatNumber(count, 0))}</span>`).join("") || '<span class="chip">No values</span>'}
          </div>
        </div>
      `).join("");
      const summaryLineChips = (analysis.summary_lines || "")
        .split("\n")
        .filter(Boolean)
        .map((line) => `<span class="chip">${escapeHtml(line)}</span>`)
        .join("");
      const warningItems = (analysis.warnings || []).slice(0, 5).map((item) => `<li>${escapeHtml(item)}</li>`).join("");

      ids.analysisText.innerHTML = `
        <div class="analysis-grid">
          ${summaryCards.map((item) => `
            <div class="summary-card">
              <strong>${escapeHtml(item.value)}</strong>
              <span>${escapeHtml(item.label)}</span>
            </div>
          `).join("")}
        </div>
        <div class="analysis-block">
          <h3>Quick read</h3>
          <ul class="insight-list">${insightItems}</ul>
          <div class="chip-list">${summaryLineChips || '<span class="chip">No summary available yet</span>'}</div>
        </div>
        <div class="analysis-block">
          <h3>Data cautions</h3>
          ${warningItems
            ? `<ul class="insight-list">${warningItems}</ul>`
            : '<p class="empty-copy">No major rule-based cautions were detected for the current dataset view.</p>'}
        </div>
        <div class="analysis-block">
          <h3>Strongest relationships</h3>
          ${relationshipRows
            ? `<div class="table-wrap"><table class="mini-table"><thead><tr><th>Field A</th><th>Field B</th><th>Correlation</th></tr></thead><tbody>${relationshipRows}</tbody></table></div>`
            : '<p class="empty-copy">Not enough numeric fields were available to compare relationships.</p>'}
        </div>
        <div class="analysis-block">
          <h3>Group comparison${groupComparison ? ` for ${escapeHtml(groupComparison.group_column)}` : ""}</h3>
          ${groupRows
            ? `<div class="table-wrap"><table class="mini-table"><thead><tr><th>Metric</th><th>Highest group</th><th>Lowest group</th><th>Difference</th></tr></thead><tbody>${groupRows}</tbody></table></div>`
            : '<p class="empty-copy">No categorical split was available for a group comparison in this dataset.</p>'}
        </div>
        <div class="analysis-block">
          <h3>Sample numeric summary</h3>
          ${numericCards
            ? `<div class="stats-grid">${numericCards}</div>`
            : '<p class="empty-copy">No numeric summary was available for the current dataset.</p>'}
        </div>
        <div class="analysis-block">
          <h3>Category counts</h3>
          ${categoryCards
            ? `<div class="stats-grid">${categoryCards}</div>`
            : '<p class="empty-copy">No categorical breakdown was available for the current dataset.</p>'}
        </div>
      `;
    }

    function updateColumnControls(schema) {
      const columns = Object.keys(schema);
      state.schema = schema;
      populateMultiSelect(ids.selectedColumns, columns);
      populateSelect(ids.filterColumn, columns);
      populateSelect(ids.groupBy, columns);
      populateSelect(ids.aggregationColumn, columns);
      populateSelect(ids.derivedLeft, columns);
      populateSelect(ids.derivedRight, columns);
      applyRecommendedChart(schema);
    }

    function collectTransformConfig() {
      const selectedColumns = Array.from(ids.selectedColumns.selectedOptions).map((option) => option.value);
      const filters = [];
      if (ids.filterColumn.value && ids.filterOperator.value && ids.filterValue.value) {
        filters.push({ column: ids.filterColumn.value, operator: ids.filterOperator.value, value: ids.filterValue.value });
      }
      const groupBy = ids.groupBy.value ? [ids.groupBy.value] : [];
      const aggregations = [];
      if (ids.aggregationColumn.value && ids.aggregationType.value) {
        aggregations.push({ column: ids.aggregationColumn.value, operation: ids.aggregationType.value });
      }
      const derivedColumns = [];
      if (ids.derivedName.value && ids.derivedLeft.value && ids.derivedOperation.value) {
        derivedColumns.push({
          name: ids.derivedName.value.trim(),
          left: ids.derivedLeft.value,
          operation: ids.derivedOperation.value,
          right: ids.derivedLiteral.value.trim() || ids.derivedRight.value
        });
      }
      return { selected_columns: selectedColumns, filters, group_by: groupBy, aggregations, derived_columns: derivedColumns };
    }

    function buildChartRequestPayload() {
      return {
        dataset_id: state.datasetId,
        dataset_state: state.datasetState,
        config: collectTransformConfig(),
        chart_type: ids.chartType.value,
        x_column: ids.xColumn.value,
        y_column: ids.yColumn.value || null,
        title: ids.chartTitle.value || null,
        format: ids.chartFormat.value
      };
    }

    async function fetchJson(url, options) {
      const response = await fetch(url, options);
      const data = await response.json().catch(() => ({}));
      if (!response.ok) throw new Error(data.error || "Request failed.");
      return data;
    }

    async function applyTransformPreview() {
      if (!state.datasetId) {
        setStatus("Upload a dataset first.");
        setRecommendation("Start by uploading a dataset. The app will prepare a suggested chart automatically.");
        return;
      }
      setStatus("Applying rule-based transformation preview...");
      const payload = await fetchJson("/api/transform", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ dataset_id: state.datasetId, dataset_state: state.datasetState, config: collectTransformConfig() })
      });
      state.datasetState = payload.dataset_state || state.datasetState;
      renderSchema(payload.schema);
      renderPreview(payload.preview);
      renderAnalysis(payload);
      updateColumnControls(payload.schema);
      state.lastChartUrl = null;
      state.lastChartFile = null;
      state.lastChartMime = null;
      state.lastChartRequest = null;
      ids.chartFrame.innerHTML = '<p class="subtle">Create a new chart to match the updated preview.</p>';
      setChartDownloadState(false);
      setStatus(`Preview updated. ${payload.shape.rows} rows and ${payload.shape.columns} columns in the transformed dataset.`);
    }

    ids.uploadButton.addEventListener("click", async () => {
      const file = ids.fileInput.files[0];
      if (!file) {
        setStatus("Choose a CSV, TSV, DATA, XLSX, XLS, or JSON file first.");
        setRecommendation("Choose a dataset file first. CSV is the easiest starting point.");
        return;
      }
      setStatus("Uploading and processing dataset...");
      const formData = new FormData();
      formData.append("file", file);
      try {
        const response = await fetch("/api/upload", { method: "POST", body: formData });
        const payload = await response.json();
        if (!response.ok) throw new Error(payload.error || "Upload failed.");
        state.datasetId = payload.dataset_id;
        state.datasetState = payload.dataset_state;
        renderSchema(payload.schema);
        renderPreview(payload.preview);
        renderAnalysis(payload);
        updateColumnControls(payload.schema);
        state.lastChartUrl = null;
        state.lastChartFile = null;
        state.lastChartMime = null;
        state.lastChartRequest = null;
        ids.chartFrame.innerHTML = '<p class="subtle">No chart rendered yet.</p>';
        setChartDownloadState(false);
        setStatus(`Loaded ${payload.filename} with ${payload.shape.rows} rows and ${payload.shape.columns} columns.`);
      } catch (error) {
        setStatus(error.message);
      }
    });

    ids.refreshTransform.addEventListener("click", async () => {
      try { await applyTransformPreview(); } catch (error) { setStatus(error.message); }
    });

    ids.renderChart.addEventListener("click", async () => {
      if (!state.datasetId) {
        setStatus("Upload a dataset first.");
        setRecommendation("Upload a dataset first so the app can suggest the best chart.");
        return;
      }
      if (!ensureChartSelectionValid()) {
        return;
      }
      try {
        setStatus("Rendering chart...");
        const chartRequest = buildChartRequestPayload();
        const payload = await fetchJson("/api/visualize", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(chartRequest)
        });
        state.lastChartUrl = payload.chart_data_url;
        state.lastChartFile = payload.chart_file;
        state.lastChartMime = payload.mime_type;
        state.lastChartRequest = chartRequest;
        ids.chartFrame.innerHTML = ids.chartFormat.value === "png"
          ? `<img src="${payload.chart_data_url}" alt="Rendered chart">`
          : `<iframe src="${payload.chart_data_url}" title="Rendered PDF chart"></iframe>`;
        ids.downloadChart.textContent = ids.chartFormat.value === "pdf" ? "Download PDF Chart" : "Download PNG Chart";
        setChartDownloadState(true);
        setStatus(`Chart created as ${payload.chart_file}.`);
        setRecommendation(`Chart ready. Review it below, then download the chart or export the dataset/report.`);
      } catch (error) {
        setStatus(error.message);
      }
    });

    async function downloadBinary(endpoint, payload, fallbackName) {
      const response = await fetch(endpoint, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(payload)
      });
      if (!response.ok) {
        const responsePayload = await response.json().catch(() => ({}));
        throw new Error(responsePayload.error || "Download failed.");
      }
      const blob = await response.blob();
      const disposition = response.headers.get("Content-Disposition") || "";
      const filename = disposition.split("filename=")[1]?.replace(/"/g, "") || fallbackName;
      const url = URL.createObjectURL(blob);
      const anchor = document.createElement("a");
      anchor.href = url;
      anchor.download = filename;
      anchor.click();
      URL.revokeObjectURL(url);
      return filename;
    }

    async function downloadExport(endpoint, format) {
      if (!state.datasetId) {
        setStatus("Upload a dataset first.");
        setRecommendation("Upload a dataset first so there is something to export.");
        return;
      }
      try {
        setStatus(`Preparing ${format.toUpperCase()} export...`);
        const filename = await downloadBinary(
          endpoint,
          { dataset_id: state.datasetId, dataset_state: state.datasetState, config: collectTransformConfig(), format },
          `export.${format}`
        );
        setStatus(`${filename} downloaded.`);
      } catch (error) {
        setStatus(error.message);
      }
    }

    ids.exportCsv.addEventListener("click", () => downloadExport("/api/export/dataset", "csv"));
    ids.exportXlsx.addEventListener("click", () => downloadExport("/api/export/dataset", "xlsx"));
    ids.exportReport.addEventListener("click", () => downloadExport("/api/export/report", "txt"));
    ids.chartType.addEventListener("change", () => syncChartControls());
    ids.xColumn.addEventListener("change", () => syncSuggestedTitle());
    ids.downloadChart.addEventListener("click", async () => {
      if (!state.datasetId || !state.lastChartRequest) {
        setStatus("Create a chart first.");
        return;
      }
      try {
        setStatus(`Preparing ${(state.lastChartRequest.format || "png").toUpperCase()} chart download...`);
        const filename = await downloadBinary(
          "/api/export/chart",
          state.lastChartRequest,
          state.lastChartFile || `chart.${state.lastChartRequest.format || "png"}`
        );
        setStatus(`${filename} downloaded.`);
      } catch (error) {
        setStatus(error.message);
      }
    });
  
