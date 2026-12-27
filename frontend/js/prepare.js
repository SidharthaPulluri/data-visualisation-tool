    const session = window.dataTool.requireSession("/");
    const state = session ? { ...session } : null;

    const ids = {
      datasetName: document.getElementById("datasetName"),
      datasetMeta: document.getElementById("datasetMeta"),
      status: document.getElementById("status"),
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
      schemaBody: document.getElementById("schemaBody"),
      previewMeta: document.getElementById("previewMeta"),
      previewHead: document.getElementById("previewHead"),
      previewBody: document.getElementById("previewBody"),
      previewSearch: document.getElementById("previewSearch"),
      previewSortColumn: document.getElementById("previewSortColumn"),
      previewSortDirection: document.getElementById("previewSortDirection"),
      previewSummary: document.getElementById("previewSummary"),
      analysisText: document.getElementById("analysisText"),
      undoTransform: document.getElementById("undoTransform"),
      historyMeta: document.getElementById("historyMeta"),
      historyList: document.getElementById("historyList"),
      saveWorkspaceButton: document.getElementById("saveWorkspaceButton"),
      qualityCenter: document.getElementById("qualityCenter"),
      datasetExplanation: document.getElementById("datasetExplanation"),
      tableWorkspacePanel: document.getElementById("tableWorkspacePanel"),
      tableWorkspaceMeta: document.getElementById("tableWorkspaceMeta"),
      tableWorkspaceTabs: document.getElementById("tableWorkspaceTabs")
    };

    const setStatus = (message) => window.dataTool.setStatusText(ids.status, message);

    function renderTableWorkspace() {
      window.dataTool.renderWorkspaceTablePanel({
        session: state,
        panel: ids.tableWorkspacePanel,
        meta: ids.tableWorkspaceMeta,
        tabs: ids.tableWorkspaceTabs,
        onSwitch: switchWorkspaceTable
      });
    }

    function switchWorkspaceTable(tableId) {
      window.dataTool.switchWorkspaceTable(state, tableId);
    }

    function updateColumnControls(schema) {
      const columns = Object.keys(schema);
      window.dataTool.populateMultiSelect(ids.selectedColumns, columns);
      window.dataTool.populateSelect(ids.filterColumn, columns);
      window.dataTool.populateSelect(ids.groupBy, columns);
      window.dataTool.populateSelect(ids.aggregationColumn, columns);
      window.dataTool.populateSelect(ids.derivedLeft, columns);
      window.dataTool.populateSelect(ids.derivedRight, columns);
    }

    function cloneConfig(config) {
      return JSON.parse(JSON.stringify(config || {}));
    }

    function configsEqual(left, right) {
      return JSON.stringify(cloneConfig(left)) === JSON.stringify(cloneConfig(right));
    }

    function configHasChanges(config) {
      const next = config || {};
      return Boolean(
        (next.selected_columns || []).length ||
        (next.filters || []).length ||
        (next.group_by || []).length ||
        (next.aggregations || []).length ||
        (next.derived_columns || []).length
      );
    }

    function buildHistoryLabel(config) {
      const parts = [];
      if ((config.filters || []).length) {
        const filter = config.filters[0];
        parts.push(`Filtered ${filter.column}`);
      }
      if ((config.group_by || []).length) {
        parts.push(`Grouped by ${config.group_by.join(", ")}`);
      }
      if ((config.derived_columns || []).length) {
        parts.push(`Created ${(config.derived_columns || []).length} calculated field${config.derived_columns.length === 1 ? "" : "s"}`);
      }
      if ((config.selected_columns || []).length) {
        parts.push(`Kept ${config.selected_columns.length} column${config.selected_columns.length === 1 ? "" : "s"}`);
      }
      return parts.length ? parts.slice(0, 2).join(" | ") : "Updated working view";
    }

    function normaliseHistoryState() {
      const currentConfig = cloneConfig(state.transformConfig || {});
      if (!Array.isArray(state.transformHistory) || !state.transformHistory.length) {
        state.transformHistory = [{ label: "Original cleaned view", config: {} }];
        if (configHasChanges(currentConfig)) {
          state.transformHistory.push({ label: buildHistoryLabel(currentConfig), config: currentConfig });
        }
        state.transformHistoryIndex = state.transformHistory.length - 1;
        return;
      }

      if (typeof state.transformHistoryIndex !== "number" || state.transformHistoryIndex < 0 || state.transformHistoryIndex >= state.transformHistory.length) {
        state.transformHistoryIndex = state.transformHistory.length - 1;
      }
    }

    function populateControlsFromConfig(config) {
      const next = config || {};
      const selectedColumns = new Set(next.selected_columns || []);
      Array.from(ids.selectedColumns.options).forEach((option) => {
        option.selected = selectedColumns.has(option.value);
      });

      const filter = (next.filters || [])[0] || {};
      ids.filterColumn.value = filter.column || "";
      ids.filterOperator.value = filter.operator || "";
      ids.filterValue.value = filter.value || "";

      ids.groupBy.value = (next.group_by || [])[0] || "";
      const aggregation = (next.aggregations || [])[0] || {};
      ids.aggregationColumn.value = aggregation.column || "";
      ids.aggregationType.value = aggregation.operation || "";

      const derived = (next.derived_columns || [])[0] || {};
      ids.derivedName.value = derived.name || "";
      ids.derivedOperation.value = derived.operation || "";
      ids.derivedLeft.value = derived.left || "";
      ids.derivedRight.value = derived.right && Array.from(ids.derivedRight.options).some((option) => option.value === derived.right) ? derived.right : "";
      ids.derivedLiteral.value = derived.right && ids.derivedRight.value !== derived.right ? derived.right : "";
    }

    function renderHistory() {
      const history = state.transformHistory || [];
      const activeIndex = Number(state.transformHistoryIndex || 0);

      ids.historyMeta.textContent = history[activeIndex]
        ? `Currently showing: ${history[activeIndex].label}.`
        : "The current working view is loaded.";

      ids.undoTransform.disabled = activeIndex <= 0;
      ids.historyList.innerHTML = history.map((entry, index) => `
        <li>
          <button
            type="button"
            class="history-entry${index === activeIndex ? " active" : ""}"
            data-history-index="${index}"
            ${index === activeIndex ? "disabled" : ""}
          >
            <strong>${window.dataTool.escapeHtml(entry.label)}</strong>
            <span>${index === 0 ? "Cleaned base dataset view." : "Restore this prepared snapshot."}</span>
          </button>
        </li>
      `).join("");

      ids.historyList.querySelectorAll("[data-history-index]").forEach((button) => {
        button.addEventListener("click", () => restoreHistory(Number(button.dataset.historyIndex)));
      });
    }

    function renderQualityCenter() {
      const schemaEntries = Object.entries(state.schema || {});
      const validation = state.analysis?.validation || {};
      const missingHeavy = schemaEntries.filter(([, meta]) => Number(meta.missing || 0) > (state.shape?.rows || 0) * 0.3);
      const identifiers = schemaEntries.filter(([, meta]) => meta.role === "identifier");
      const constants = schemaEntries.filter(([, meta]) => meta.role === "constant");
      const highCardinality = schemaEntries.filter(([, meta]) =>
        ["categorical", "text"].includes(meta.type) && Number(meta.unique || 0) > 12
      );
      const rateLike = schemaEntries.filter(([, meta]) => meta.role === "rate");
      const countLike = schemaEntries.filter(([, meta]) => meta.role === "count");

      function summarizeRoleExamples(entries, roleLabel, advice) {
        if (!entries.length) {
          return [];
        }
        const names = entries.slice(0, 4).map(([name]) => name);
        const extraCount = Math.max(entries.length - names.length, 0);
        const summary = `${names.join(", ")}${extraCount ? ` and ${extraCount} more` : ""} behave like ${roleLabel} fields; ${advice}`;
        return [summary];
      }

      const sections = [
        {
          title: "Parser and recovery notes",
          items: []
            .concat(state.lastUploadWarnings || [])
            .concat(validation.parser_diagnostics || [])
            .concat(validation.recovery_actions || []),
          empty: "No parser recovery actions or upload diagnostics were needed for this dataset."
        },
        {
          title: "Validation checks",
          items: []
            .concat(validation.blocking_issues || [])
            .concat(validation.warnings || []),
          empty: "No major validation issues are standing out in the current working view."
        },
        {
          title: "Missing-heavy columns",
          items: missingHeavy.map(([name, meta]) => `${name} (${window.dataTool.formatNumber(meta.missing || 0, 0)} missing values)`),
          empty: "No columns cross the high missing-value threshold in the current working view."
        },
        {
          title: "Identifier and constant fields",
          items: identifiers.map(([name]) => `${name} looks like an identifier`).concat(constants.map(([name]) => `${name} is effectively constant`)),
          empty: "No identifier-like or constant fields are standing out right now."
        },
        {
          title: "Category scale",
          items: highCardinality.map(([name, meta]) => `${name} has ${window.dataTool.formatNumber(meta.unique || 0, 0)} unique labels`),
          empty: "Category columns are currently within a chart-friendly size range."
        },
        {
          title: "Aggregation cues",
          items: summarizeRoleExamples(rateLike, "rate", "mean or latest is usually safer than sum").concat(
            summarizeRoleExamples(countLike, "count", "grouping and summing is usually meaningful")
          ),
          empty: "No strong aggregation cautions were detected from the current column roles."
        }
      ];

      ids.qualityCenter.innerHTML = sections.map((section) => `
        <div class="analysis-card">
          <h3>${window.dataTool.escapeHtml(section.title)}</h3>
          ${section.items.length
            ? `<ul class="insight-list">${section.items.map((item) => `<li>${window.dataTool.escapeHtml(item)}</li>`).join("")}</ul>`
            : `<p class="empty-copy">${window.dataTool.escapeHtml(section.empty)}</p>`}
        </div>
      `).join("");
    }

    function renderSession() {
      ids.datasetName.textContent = state.filename || "Dataset";
      ids.datasetMeta.textContent = `${window.dataTool.formatNumber(state.shape?.rows || 0, 0)} rows and ${window.dataTool.formatNumber(state.shape?.columns || 0, 0)} columns in the current saved view.`;
      renderTableWorkspace();
      window.dataTool.renderDatasetExplanation(ids.datasetExplanation, {
        filename: state.filename,
        schema: state.schema || {},
        analysis: state.analysis || {},
        shape: state.shape || {}
      });
      window.dataTool.renderSchema(ids.schemaBody, state.schema || {});
      renderFilteredPreview();
      window.dataTool.renderAnalysis(ids.analysisText, state.analysis || {}, state.shape || {});
      updateColumnControls(state.schema || {});
      populateControlsFromConfig(state.transformConfig || {});
      renderHistory();
      renderQualityCenter();
    }

    function renderFilteredPreview() {
      const rows = window.dataTool.filterPreviewRows(state.preview || [], {
        searchTerm: ids.previewSearch.value,
        sortColumn: ids.previewSortColumn.value,
        sortDirection: ids.previewSortDirection.value,
      });

      window.dataTool.populateSelect(ids.previewSortColumn, window.dataTool.getPreviewColumns(state.preview || []));
      if (!Array.from(ids.previewSortColumn.options).some((option) => option.value === ids.previewSortColumn.value)) {
        ids.previewSortColumn.value = "";
      }

      window.dataTool.renderPreview(ids.previewHead, ids.previewBody, ids.previewMeta, rows);
      ids.previewMeta.textContent = `Showing ${rows.length} preview row${rows.length === 1 ? "" : "s"} after the current table search and sort settings.`;
      ids.previewSummary.innerHTML = window.dataTool.summarizePreviewColumns(rows).map((item) => `<span class="chip">${window.dataTool.escapeHtml(item.label)}</span>`).join("");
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

    async function applyTransformConfig(config, options = {}) {
      const nextConfig = cloneConfig(config);
      try {
        setStatus(options.loadingStatus || "Applying rule-based transformations...");
        const payload = await window.dataTool.fetchJson("/api/transform", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            dataset_id: state.datasetId,
            dataset_state: state.datasetState,
            config: nextConfig
          })
        });

        state.datasetState = payload.dataset_state;
        state.schema = payload.schema;
        state.preview = payload.preview;
        state.analysis = payload.analysis;
        state.shape = payload.shape;
        state.transformConfig = nextConfig;
        state.transformSteps = payload.steps || [];
        state.charts = [];
        state.activeChartId = null;
        state.chartConfig = null;

        if (options.recordHistory) {
          const currentEntry = state.transformHistory[state.transformHistoryIndex];
          if (!currentEntry || !configsEqual(currentEntry.config, nextConfig)) {
            const nextHistory = state.transformHistory.slice(0, state.transformHistoryIndex + 1);
            nextHistory.push({ label: buildHistoryLabel(nextConfig), config: nextConfig });
            state.transformHistory = nextHistory;
            state.transformHistoryIndex = nextHistory.length - 1;
          }
        } else if (typeof options.historyIndex === "number") {
          state.transformHistoryIndex = options.historyIndex;
        }

        window.dataTool.saveSession(state);
        renderSession();
        setStatus(options.successStatus || `Preview updated. ${payload.shape.rows} rows and ${payload.shape.columns} columns in the current view.`);
      } catch (error) {
        setStatus(error.message);
      }
    }

    async function restoreHistory(index) {
      if (index < 0 || index >= (state.transformHistory || []).length) {
        return;
      }
      const entry = state.transformHistory[index];
      await applyTransformConfig(entry.config || {}, {
        recordHistory: false,
        historyIndex: index,
        loadingStatus: `Restoring ${entry.label.toLowerCase()}...`,
        successStatus: `Restored ${entry.label.toLowerCase()}.`
      });
    }

    async function saveWorkspace() {
      try {
        await window.dataTool.saveWorkspaceFlow({
          state,
          lastPage: "/prepare",
          fetchJson: window.dataTool.fetchJson,
          setStatus
        });
      } catch (error) {
        setStatus(error.message);
      }
    }

    ids.refreshTransform.addEventListener("click", async () => {
      const nextConfig = collectTransformConfig();
      await applyTransformConfig(nextConfig, {
        recordHistory: true,
        loadingStatus: "Applying rule-based transformations...",
        successStatus: "Preview updated with your latest preparation changes."
      });
    });

    ids.undoTransform.addEventListener("click", async () => {
      if ((state.transformHistoryIndex || 0) <= 0) {
        setStatus("You are already at the original cleaned view.");
        return;
      }
      await restoreHistory(state.transformHistoryIndex - 1);
    });
    ids.saveWorkspaceButton.addEventListener("click", saveWorkspace);
    ids.previewSearch.addEventListener("input", renderFilteredPreview);
    ids.previewSortColumn.addEventListener("change", renderFilteredPreview);
    ids.previewSortDirection.addEventListener("change", renderFilteredPreview);

    if (state) {
      normaliseHistoryState();
      renderSession();
      setStatus("Dataset loaded. Review the schema and apply any optional preparation changes.");
    }
  
