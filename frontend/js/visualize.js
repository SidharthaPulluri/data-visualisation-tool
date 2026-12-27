    const session = window.dataTool.requireSession("/");
    const state = session
      ? {
          ...session,
          charts: [],
          activeChartId: session.activeChartId || null,
          dashboardMode: session.dashboardMode || "single",
          dashboardColumns: Number(session.dashboardColumns || 2),
          lastSuggestedTitle: "",
          hydratingCharts: false
        }
      : null;

    const ids = {
      datasetName: document.getElementById("datasetName"),
      datasetMeta: document.getElementById("datasetMeta"),
      recommendationText: document.getElementById("recommendationText"),
      recommendationPanel: document.getElementById("recommendationPanel"),
      chartType: document.getElementById("chartType"),
      chartFormat: document.getElementById("chartFormat"),
      xColumnWrap: document.getElementById("xColumnWrap"),
      xColumnLabel: document.getElementById("xColumnLabel"),
      xColumn: document.getElementById("xColumn"),
      rowColumnWrap: document.getElementById("rowColumnWrap"),
      rowColumn: document.getElementById("rowColumn"),
      groupColumnWrap: document.getElementById("groupColumnWrap"),
      groupColumnLabel: document.getElementById("groupColumnLabel"),
      groupColumn: document.getElementById("groupColumn"),
      yColumnWrap: document.getElementById("yColumnWrap"),
      yColumnLabel: document.getElementById("yColumnLabel"),
      yColumn: document.getElementById("yColumn"),
      sizeColumnWrap: document.getElementById("sizeColumnWrap"),
      sizeColumn: document.getElementById("sizeColumn"),
      chartTitle: document.getElementById("chartTitle"),
      aggregationWrap: document.getElementById("aggregationWrap"),
      aggregation: document.getElementById("aggregation"),
      sortOrderWrap: document.getElementById("sortOrderWrap"),
      sortOrder: document.getElementById("sortOrder"),
      topNWrap: document.getElementById("topNWrap"),
      topN: document.getElementById("topN"),
      binsWrap: document.getElementById("binsWrap"),
      bins: document.getElementById("bins"),
      palette: document.getElementById("palette"),
      labelRotation: document.getElementById("labelRotation"),
      decimalPlaces: document.getElementById("decimalPlaces"),
      showValueLabels: document.getElementById("showValueLabels"),
      renderChart: document.getElementById("renderChart"),
      createNewChart: document.getElementById("createNewChart"),
      saveWorkspaceButton: document.getElementById("saveWorkspaceButton"),
      downloadChart: document.getElementById("downloadChart"),
      exportDashboard: document.getElementById("exportDashboard"),
      exportCsv: document.getElementById("exportCsv"),
      exportXlsx: document.getElementById("exportXlsx"),
      exportReport: document.getElementById("exportReport"),
      singleViewButton: document.getElementById("singleViewButton"),
      gridViewButton: document.getElementById("gridViewButton"),
      backToGrid: document.getElementById("backToGrid"),
      gridColumns: document.getElementById("gridColumns"),
      chartTabs: document.getElementById("chartTabs"),
      chartLibraryActions: document.getElementById("chartLibraryActions"),
      chartNameInput: document.getElementById("chartNameInput"),
      chartEditState: document.getElementById("chartEditState"),
      chartNoteInput: document.getElementById("chartNoteInput"),
      saveChartName: document.getElementById("saveChartName"),
      resetChartForm: document.getElementById("resetChartForm"),
      applyRecommendedChart: document.getElementById("applyRecommendedChart"),
      saveChartNote: document.getElementById("saveChartNote"),
      duplicateChart: document.getElementById("duplicateChart"),
      moveChartLeft: document.getElementById("moveChartLeft"),
      moveChartRight: document.getElementById("moveChartRight"),
      removeChart: document.getElementById("removeChart"),
      chartFrame: document.getElementById("chartFrame"),
      chartGrid: document.getElementById("chartGrid"),
      chartEmpty: document.getElementById("chartEmpty"),
      chartLibraryMeta: document.getElementById("chartLibraryMeta"),
      chartBadge: document.getElementById("chartBadge"),
      activeChartSummary: document.getElementById("activeChartSummary"),
      chartFilterGuide: document.getElementById("chartFilterGuide"),
      chartFilterItems: document.getElementById("chartFilterItems"),
      activePreviewFilter: document.getElementById("activePreviewFilter"),
      clearPreviewFilter: document.getElementById("clearPreviewFilter"),
      chartMeaning: document.getElementById("chartMeaning"),
      previewSearch: document.getElementById("previewSearch"),
      previewSortColumn: document.getElementById("previewSortColumn"),
      previewSortDirection: document.getElementById("previewSortDirection"),
      previewSummary: document.getElementById("previewSummary"),
      previewMeta: document.getElementById("previewMeta"),
      previewHead: document.getElementById("previewHead"),
      previewBody: document.getElementById("previewBody"),
      status: document.getElementById("status"),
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

    function setRecommendation(message) {
      ids.recommendationText.textContent = message;
    }

    function recommendationMatchesForm(recommendation) {
      if (!recommendation) return false;
      return (
        ids.chartType.value === recommendation.chartType
        && (recommendation.xColumn || "") === (ids.xColumn.value || "")
        && (recommendation.yColumn || "") === (ids.yColumn.value || "")
        && ((recommendation.chartOptions?.group_column || "") === (ids.groupColumn.value || ""))
        && ((recommendation.chartOptions?.size_column || "") === (ids.sizeColumn.value || ""))
        && ((recommendation.chartOptions?.row_column || "") === (ids.rowColumn.value || ""))
      );
    }

    function renderRecommendationPanel() {
      const recommendations = state.recommendations || [];
      if (!recommendations.length) {
        ids.recommendationPanel.innerHTML = "";
        return;
      }

      ids.recommendationPanel.innerHTML = recommendations.map((recommendation, index) => `
        <article class="recommendation-card${recommendationMatchesForm(recommendation) ? " active" : ""}">
          <div class="recommendation-rank">Option ${index + 1}</div>
          <strong>${window.dataTool.escapeHtml(recommendation.title)}</strong>
          <p>${window.dataTool.escapeHtml(recommendation.message)}</p>
          <span class="recommendation-why">${window.dataTool.escapeHtml(recommendation.why)}</span>
          <button type="button" class="ghost recommendation-apply" data-recommendation-index="${index}">
            Use this chart
          </button>
        </article>
      `).join("");

      ids.recommendationPanel.querySelectorAll("[data-recommendation-index]").forEach((button) => {
        button.addEventListener("click", () => {
          const recommendation = recommendations[Number(button.dataset.recommendationIndex)];
          applyRecommendation(recommendation);
          setStatus(`${recommendation.title} loaded into the chart form.`);
        });
      });
    }

    function toChartId() {
      return `chart_${Date.now()}_${Math.random().toString(36).slice(2, 8)}`;
    }

    function defaultChartOptions() {
      return {
        aggregation: "auto",
        sort_order: "desc",
        top_n: 12,
        row_column: "",
        group_column: "",
        size_column: "",
        bins: 20,
        palette: "blue",
        label_rotation: "auto",
        decimal_places: 2,
        show_value_labels: false
      };
    }

    function getSavedCharts() {
      return state.charts || [];
    }

    function getActiveChart() {
      return getSavedCharts().find((chart) => chart.id === state.activeChartId) || null;
    }

    function buildChartLabelFromPayload(chartLike) {
      if (!chartLike) return "Saved chart";
      if (chartLike.title) return chartLike.title;
      return `${chartLike.chart_type} | ${chartLike.x_column}${chartLike.y_column ? ` vs ${chartLike.y_column}` : ""}`;
    }

    function filtersEqual(left, right) {
      return JSON.stringify(left || null) === JSON.stringify(right || null);
    }

    function buildChartComparisonPayload(chart) {
      if (!chart) return null;
      return {
        chart_type: chart.chart_type,
        x_column: chart.x_column,
        y_column: chart.y_column || null,
        title: chart.title || null,
        format: chart.format || "png",
        note: chart.note || "",
        chart_options: { ...defaultChartOptions(), ...(chart.chart_options || {}) }
      };
    }

    function persistState() {
      state.chartConfig = getActiveChart() || null;
      state.activeChartId = state.activeChartId || null;
      state.dashboardMode = state.dashboardMode || "single";
      state.dashboardColumns = Number(state.dashboardColumns || 2);
      window.dataTool.saveSession(state);
    }

    function normaliseLegacyCharts() {
      const existingCharts = Array.isArray(session?.charts) ? session.charts : [];
      const legacyChart = session?.chartConfig && (session.chartConfig.chart_data_url || session.chartConfig.chart_type)
        ? [{
            ...session.chartConfig,
            id: session.chartConfig.id || session.chartConfig.chart_id || toChartId(),
            label: session.chartConfig.title || session.chartConfig.chart_file || "Saved chart"
          }]
        : [];
      state.charts = [...existingCharts, ...legacyChart].filter((chart, index, array) =>
        chart?.chart_type && chart?.x_column && array.findIndex((candidate) => candidate.id === chart.id) === index
      ).map((chart) => ({
        ...chart,
        note: chart.note || "",
        chart_options: { ...defaultChartOptions(), ...(chart.chart_options || {}) }
      }));
      if (!state.activeChartId && state.charts.length) {
        state.activeChartId = state.charts[state.charts.length - 1].id;
      }
    }

    function renderChartMarkup(chart) {
      if (!chart.chart_data_url) {
        return '<div class="empty-copy">Restoring chart preview...</div>';
      }
      const chartFormat = chart.format || "png";
      return chartFormat === "png"
        ? `<img src="${chart.chart_data_url}" alt="${window.dataTool.escapeHtml(chart.label || chart.title || 'Rendered chart')}">`
        : `<iframe src="${chart.chart_data_url}" title="${window.dataTool.escapeHtml(chart.label || chart.title || 'Rendered PDF chart')}"></iframe>`;
    }

    function updateViewModeButtons() {
      ids.singleViewButton.classList.toggle("secondary", state.dashboardMode === "single");
      ids.gridViewButton.classList.toggle("secondary", state.dashboardMode === "grid");
      ids.singleViewButton.classList.toggle("ghost", state.dashboardMode !== "single");
      ids.gridViewButton.classList.toggle("ghost", state.dashboardMode !== "grid");
      ids.gridColumns.value = String(state.dashboardColumns || 2);
      ids.gridColumns.disabled = state.dashboardMode !== "grid";
      ids.backToGrid.style.display = state.dashboardMode === "single" && getSavedCharts().length > 1 ? "inline-flex" : "none";
      ids.renderChart.textContent = getSavedCharts().length ? "Update Active Chart" : "Create Chart";
      document.querySelectorAll("[data-layout-preset]").forEach((button) => {
        const isActive = Number(button.dataset.layoutPreset) === Number(state.dashboardColumns || 2);
        button.classList.toggle("secondary", isActive && state.dashboardMode === "grid");
        button.classList.toggle("ghost", !isActive || state.dashboardMode !== "grid");
      });
    }

    function populateFormFromChart(chart) {
      if (!chart) return;
      ids.chartType.value = chart.chart_type || ids.chartType.value;
      ids.chartFormat.value = chart.format || ids.chartFormat.value;
      const chartOptions = { ...defaultChartOptions(), ...(chart.chart_options || {}) };
      ids.aggregation.value = chartOptions.aggregation || "auto";
      ids.sortOrder.value = chartOptions.sort_order || "desc";
      ids.topN.value = chartOptions.top_n || 12;
      ids.bins.value = chartOptions.bins || 20;
      ids.palette.value = chartOptions.palette || "blue";
      ids.labelRotation.value = String(chartOptions.label_rotation ?? "auto");
      ids.decimalPlaces.value = chartOptions.decimal_places ?? 2;
      ids.showValueLabels.checked = Boolean(chartOptions.show_value_labels);
      syncChartControls(true);
      if (chart.x_column) ids.xColumn.value = chart.x_column;
      ids.rowColumn.value = chartOptions.row_column || "";
      ids.groupColumn.value = chartOptions.group_column || "";
      ids.yColumn.value = chart.y_column || "";
      ids.sizeColumn.value = chartOptions.size_column || "";
      ids.chartTitle.value = chart.title || chart.label || ids.chartTitle.value;
      ids.chartNoteInput.value = chart.note || "";
    }

    function renderPreviewForActiveChart() {
      const activeChart = getActiveChart();
      const previewRows = activeChart?.filtered_preview || state.preview || [];
      window.dataTool.populateSelect(ids.previewSortColumn, window.dataTool.getPreviewColumns(previewRows));
      const filteredRows = window.dataTool.filterPreviewRows(previewRows, {
        searchTerm: ids.previewSearch.value,
        sortColumn: ids.previewSortColumn.value,
        sortDirection: ids.previewSortDirection.value,
      });
      window.dataTool.renderPreview(ids.previewHead, ids.previewBody, ids.previewMeta, filteredRows);
      ids.previewSummary.innerHTML = window.dataTool.summarizePreviewColumns(filteredRows).map((item) => `<span class="chip">${window.dataTool.escapeHtml(item.label)}</span>`).join("");

      if (activeChart?.preview_filter && activeChart?.filtered_preview_shape) {
        const totalRows = window.dataTool.formatNumber(activeChart.filtered_preview_shape.rows || 0, 0);
        ids.previewMeta.textContent = `Showing ${filteredRows.length} preview row${filteredRows.length === 1 ? "" : "s"} for ${activeChart.preview_filter.filter_label || activeChart.preview_filter.label || "the selected chart filter"} (${totalRows} total matching rows before table search).`;
      } else if (activeChart) {
        ids.previewMeta.textContent = `Showing ${filteredRows.length || 0} preview row${filteredRows.length === 1 ? "" : "s"} from the current processed dataset for the selected chart.`;
      } else {
        ids.previewMeta.textContent = `Showing ${filteredRows.length || 0} preview row${filteredRows.length === 1 ? "" : "s"} from the current prepared dataset.`;
      }
    }

    function updateChartEditState() {
      const activeChart = getActiveChart();
      renderRecommendationPanel();
      if (!activeChart) {
        ids.chartEditState.textContent = "Choose a chart to edit it in place.";
        ids.resetChartForm.disabled = true;
        return;
      }

      const formPayload = buildChartRequestPayload();
      const activePayload = buildChartComparisonPayload(activeChart);
      const isSynced = JSON.stringify(formPayload) === JSON.stringify(activePayload);
      ids.chartEditState.textContent = isSynced
        ? "Form matches the active saved chart."
        : "Form has unsaved changes for the active chart.";
      ids.resetChartForm.disabled = false;
    }

    function renderChartFilterPanel() {
      const activeChart = getActiveChart();
      if (!activeChart) {
        ids.chartFilterGuide.textContent = "Pick a saved chart to see filterable bars, bins, time points, or heatmap cells.";
        ids.activePreviewFilter.textContent = "";
        ids.chartFilterItems.innerHTML = "";
        ids.clearPreviewFilter.disabled = true;
        return;
      }

      const plotData = activeChart.plot_data || {};
      ids.chartFilterGuide.textContent = plotData.summary || "This chart does not expose clickable table filters yet.";
      ids.clearPreviewFilter.disabled = !activeChart.preview_filter;
      ids.activePreviewFilter.textContent = activeChart.preview_filter
        ? `Table filter active: ${activeChart.preview_filter.filter_label || activeChart.preview_filter.label || "Chart selection"}`
        : "No chart-driven table filter is active.";

      if (!plotData.items || !plotData.items.length) {
        ids.chartFilterItems.innerHTML = '<p class="empty-copy">No chart-linked filters are available for this visual yet.</p>';
        return;
      }

      ids.chartFilterItems.innerHTML = plotData.items.map((item) => {
        const isActive = activeChart.preview_filter && filtersEqual(activeChart.preview_filter.conditions, item.conditions);
        const disabled = item.disabled || !item.conditions || !item.conditions.length;
        return `
          <button
            type="button"
            class="filter-chip${isActive ? " active" : ""}"
            data-filter-id="${window.dataTool.escapeHtml(item.id || item.label)}"
            ${disabled ? "disabled" : ""}
          >
            <strong>${window.dataTool.escapeHtml(item.label)}</strong>
            <span>${window.dataTool.escapeHtml(item.value_text || "")}</span>
          </button>
        `;
      }).join("");

      Array.from(ids.chartFilterItems.querySelectorAll("[data-filter-id]")).forEach((button, index) => {
        const item = plotData.items[index];
        if (!item || item.disabled || !item.conditions || !item.conditions.length) {
          return;
        }
        button.addEventListener("click", () => applyChartPreviewFilter(item));
      });
    }

    function updateChartOptionVisibility() {
      const chartType = ids.chartType.value;
      const showRowColumn = chartType === "heatmap";
      const showGroupColumn = ["grouped_bar", "stacked_bar", "density", "beeswarm", "bubble"].includes(chartType);
      const showSizeColumn = chartType === "bubble";
      const showAggregation = ["bar", "pie", "line", "area", "heatmap", "grouped_bar", "stacked_bar"].includes(chartType);
      const showSorting = ["bar", "pie", "heatmap", "grouped_bar", "stacked_bar"].includes(chartType);
      const showTopN = ["bar", "pie", "heatmap", "grouped_bar", "stacked_bar", "beeswarm"].includes(chartType);
      const showBins = ["histogram", "hexbin"].includes(chartType);
      const showYColumn = !["histogram", "box", "feature_graph", "density"].includes(chartType);

      ids.rowColumnWrap.style.display = showRowColumn ? "block" : "none";
      ids.groupColumnWrap.style.display = showGroupColumn ? "block" : "none";
      ids.sizeColumnWrap.style.display = showSizeColumn ? "block" : "none";
      ids.aggregationWrap.style.display = showAggregation ? "block" : "none";
      ids.sortOrderWrap.style.display = showSorting ? "block" : "none";
      ids.topNWrap.style.display = showTopN ? "block" : "none";
      ids.binsWrap.style.display = showBins ? "block" : "none";
      ids.yColumnWrap.style.display = showYColumn ? "block" : "none";
      ids.xColumnLabel.textContent = chartType === "feature_graph" ? "Focus column" : "X column";
      ids.groupColumnLabel.textContent = chartType === "bubble" ? "Color split" : "Group column";
      ids.yColumnLabel.textContent = chartType === "heatmap" ? "Value column" : "Y column";
      updateChartEditState();
    }

    function getColumnMeta(columnName) {
      return state.schema?.[columnName] || {};
    }

    function describeColumn(columnName) {
      if (!columnName) return "selected field";
      const meta = getColumnMeta(columnName);
      const roleLabels = {
        time: "time field",
        geography: "place or region field",
        rate: "rate or percentage measure",
        count: "count measure",
        measure: "numeric measure",
        category: "category field",
        descriptor: "label field",
        identifier: "identifier field",
        constant: "constant field"
      };
      const roleText = roleLabels[meta.role] || (meta.type ? `${meta.type} field` : "field");
      return `${columnName} (${roleText})`;
    }

    function buildChartExplanation(chart) {
      if (!chart) {
        return {
          shows: "Pick or create a chart to see a plain-English explanation here.",
          read: "The app will explain how to interpret the selected chart.",
          notes: []
        };
      }

      const xDescription = describeColumn(chart.x_column);
      const yDescription = chart.y_column ? describeColumn(chart.y_column) : "";
      const chartOptions = { ...defaultChartOptions(), ...(chart.chart_options || {}) };
      const rowDescription = chartOptions.row_column ? describeColumn(chartOptions.row_column) : "";
      const xMeta = getColumnMeta(chart.x_column);
      const yMeta = getColumnMeta(chart.y_column);
      const rowMeta = getColumnMeta(chartOptions.row_column);
      const extraNotes = [];
      const noteSet = new Set();

      function addNote(note) {
        if (!note || noteSet.has(note)) return;
        noteSet.add(note);
        extraNotes.push(note);
      }

      function addMissingNote(meta) {
        const warning = (meta.warnings || []).find((item) => item.includes("High missing-value rate"));
        if (warning) {
          addNote(warning);
        }
      }

      if (xMeta.warnings?.length) {
        addMissingNote(xMeta);
      }
      if (yMeta.warnings?.length) {
        addMissingNote(yMeta);
      }

      let shows = "";
      let read = "";
      switch (chart.chart_type) {
        case "bar":
          shows = chart.y_column
            ? `This bar chart compares ${yDescription} across ${xDescription}. Each bar represents one group from ${chart.x_column}, and the bar height shows the plotted value for ${chart.y_column}.`
            : `This bar chart compares categories in ${xDescription}. Each bar represents one group from ${chart.x_column}.`;
          read = "Compare bar heights from left to right. Taller bars indicate larger values or larger group totals.";
          if (xMeta.role === "geography") {
            addNote("Because the X axis is a place or region field, this chart is useful for comparing locations side by side.");
          }
          if (yMeta.role === "rate") {
            addNote("Because the measure is a rate or percentage, compare relative levels rather than trying to add the values together.");
          } else if (yMeta.role === "count") {
            addNote("Because the measure is a count, taller bars generally mean more cases, records, or total volume.");
          }
          break;
        case "pie":
          shows = chart.y_column
            ? `This pie chart shows how ${yDescription} is split across ${xDescription}. Each slice is one ${chart.x_column} group, and the slice size shows that group's share of the total.`
            : `This pie chart shows how the categories in ${xDescription} are divided into parts of a whole.`;
          read = "Look at the relative slice sizes rather than exact angles. Larger slices contribute more to the overall total.";
          if ((xMeta.warnings || []).some((item) => item.includes("Many unique labels"))) {
            addNote("This field has many labels, so pie charts can become hard to read unless you keep only the top categories.");
          }
          if (yMeta.role === "rate") {
            addNote("Pie charts work best when the values represent meaningful parts of one whole, so check that these percentages are comparable.");
          } else if (yMeta.role === "count") {
            addNote("Because the measure is a count, each slice shows that group's share of the total count.");
          }
          break;
        case "histogram":
          shows = `This histogram shows the distribution of ${xDescription}. The horizontal axis shows ranges of values, and the vertical axis shows how many rows fall into each range.`;
          read = "Read it by looking for where the bars cluster, where the distribution thins out, and whether there is a long tail on either side.";
          if (xMeta.role === "rate") {
            addNote("Because this is a rate or percentage field, the chart helps you see whether most rows stay low, cluster in the middle, or spread toward high values.");
          }
          break;
        case "box":
          shows = `This box plot summarizes the spread of ${xDescription}. Use it to see the typical range, the middle values, and whether there are possible outliers.`;
          read = "Focus on the middle box for the usual range, the center line for the median, and isolated points for possible outliers.";
          if (xMeta.role === "rate") {
            addNote("Because this is a rate or percentage field, the box plot is useful for spotting unusually high or low values.");
          }
          break;
        case "line":
        case "area":
          shows = chart.y_column
            ? `This ${chart.chart_type} chart shows how ${yDescription} changes across ${xDescription}. Read it from left to right to understand the trend over time or sequence.`
            : `This ${chart.chart_type} chart shows how the selected values move across ${xDescription}.`;
          read = chart.chart_type === "area"
            ? "Follow the filled area from left to right and watch for growth, decline, flat periods, and sudden jumps."
            : "Follow the line from left to right and watch for upward moves, downward moves, flat periods, and sudden jumps.";
          if (xMeta.role === "time") {
            addNote("The X axis is a time field, so this chart is mainly useful for spotting trends, rises, and drops over time.");
          }
          if (yMeta.role === "rate") {
            addNote("Because the measure is a rate or percentage, focus on whether the line rises, falls, or stays stable over time.");
          } else if (yMeta.role === "count") {
            addNote("Because the measure is a count, higher points on the line mean more total volume at that point in time.");
          }
          break;
        case "scatter":
          shows = `This scatter plot shows the relationship between ${xDescription} and ${yDescription}. Each point represents one row from the prepared dataset.`;
          read = "Look for whether the points rise together, fall apart, cluster into groups, or contain unusual outliers.";
          if (xMeta.role === "rate" || yMeta.role === "rate") {
            addNote("Use this scatter plot to see whether higher values in one measure tend to appear alongside higher or lower values in the other.");
          }
          break;
        case "bubble":
          shows = `This bubble chart compares ${xDescription} against ${yDescription}, while bubble size comes from ${describeColumn(chartOptions.size_column)}${chartOptions.group_column ? ` and color splits the points by ${describeColumn(chartOptions.group_column)}` : ""}.`;
          read = "Read horizontal position, vertical position, and bubble size together. Large bubbles are more important on the size field, while clusters show repeated combinations.";
          addNote("Bubble charts are best when the size field is a meaningful third measure, not just a weak numeric field with tiny variation.");
          break;
        case "hexbin":
          shows = `This hexbin chart summarizes the relationship between ${xDescription} and ${yDescription} by grouping nearby points into hexagonal bins.`;
          read = "Look for darker or denser hexagons to find where many rows overlap. It works like a compressed scatter plot when raw points would pile up.";
          addNote("Use hexbin when a scatter plot would become too crowded to read clearly.");
          break;
        case "density":
          shows = chartOptions.group_column
            ? `This density plot shows where ${xDescription} tends to concentrate, split by ${describeColumn(chartOptions.group_column)}.`
            : `This density plot shows where values of ${xDescription} are most concentrated.`;
          read = "Higher peaks mean more rows cluster in that value range. Multiple curves help you compare where different groups tend to sit.";
          addNote("Density plots summarize shape smoothly, so use them for overall distribution patterns rather than exact row counts.");
          break;
        case "beeswarm":
          shows = `This beeswarm plot shows individual rows of ${yDescription} inside each ${xDescription} category${chartOptions.group_column ? `, with color split by ${describeColumn(chartOptions.group_column)}` : ""}.`;
          read = "Compare the vertical spread inside each category. Dense stacks, wide spreads, and isolated dots help reveal variation that a single average would hide.";
          addNote("Beeswarm plots are especially useful when you want row-level spread without the overplotting of a plain strip chart.");
          break;
        case "grouped_bar":
          shows = `This grouped bar chart compares ${yDescription || "row counts"} across ${xDescription}, with bars split by ${describeColumn(chartOptions.group_column)}.`;
          read = "Compare bars within each category first, then compare the same color across categories to see which split group leads or lags.";
          addNote("Grouped bars are useful when the second split field matters as much as the main category.");
          break;
        case "stacked_bar":
          shows = `This stacked bar chart compares totals across ${xDescription}, while each bar segment shows how ${describeColumn(chartOptions.group_column)} contributes to that total.`;
          read = "Read total bar height for the full amount, then compare segment sizes inside each bar to understand composition.";
          addNote("Stacked bars are best when you care about both the total and the internal mix of each category.");
          break;
        case "feature_graph":
          shows = `This feature relationship graph treats dataset columns as nodes. ${chart.x_column} is the current focus field, larger nodes are more important, and closer nodes indicate stronger dependencies or associations.`;
          read = "Start with the highlighted focus node, then follow nearby nodes and thicker links. Clusters suggest groups of fields that move together, split rows similarly, or share strong categorical association.";
          addNote("This view compares fields with one another, not individual rows, so it explains dataset structure rather than row-level outliers.");
          if (xMeta.role === "identifier") {
            addNote("Identifier-like fields rarely create meaningful relationships here, so choosing a measure, rate, category, geography, or time field as the focus is usually more useful.");
          }
          break;
        case "heatmap":
          shows = `This heatmap compares ${rowDescription} against ${xDescription}${chart.y_column ? ` using ${yDescription} to color each cell` : " by counting how many rows fall into each combination"}.`;
          read = "Read across rows and columns and compare color intensity. Darker cells indicate larger values or denser combinations.";
          if (rowMeta.role === "geography" || xMeta.role === "geography") {
            addNote("Heatmaps work well here because place-based comparisons can be scanned quickly across many rows and columns.");
          }
          if (yMeta.role === "rate") {
            addNote("Because the cell values are rates or percentages, compare relative intensity rather than adding cells together.");
          }
          break;
        default:
          shows = `This chart uses ${xDescription}${chart.y_column ? ` and ${yDescription}` : ""} to visualize the prepared data.`;
          read = "Use the axes and labels to understand which fields are being compared and how values change across the chart.";
      }

      return {
        shows,
        read,
        notes: extraNotes.slice(0, 3)
      };
    }

    function renderActiveChartSummary() {
      const activeChart = getActiveChart();
      if (!activeChart) {
        ids.activeChartSummary.innerHTML = "";
        ids.chartMeaning.innerHTML = `
          <div class="meaning-panel">
            <strong>What this chart shows</strong>
            <p class="helper">Pick or create a chart to see a plain-English explanation here.</p>
          </div>
          <div class="meaning-panel">
            <strong>How to read it</strong>
            <p class="helper">The app will explain how to interpret the selected chart.</p>
          </div>
          <div class="meaning-panel">
            <strong>Things to note</strong>
            <p class="helper">Important cautions and interpretation notes will appear here when needed.</p>
          </div>
        `;
        return;
      }

      const chips = [
        `Chart: ${activeChart.label || activeChart.title || "Saved chart"}`,
        `Type: ${activeChart.chart_type || "unknown"}`,
        `${activeChart.chart_type === "feature_graph" ? "Focus" : "X"}: ${activeChart.x_column || "n/a"}`
      ];
      const chartOptions = { ...defaultChartOptions(), ...(activeChart.chart_options || {}) };
      if (chartOptions.group_column) {
        chips.push(`Group: ${chartOptions.group_column}`);
      }
      if (chartOptions.size_column) {
        chips.push(`Size: ${chartOptions.size_column}`);
      }
      if (chartOptions.row_column) {
        chips.push(`Row: ${chartOptions.row_column}`);
      }
      if (activeChart.y_column) {
        chips.push(`Y: ${activeChart.y_column}`);
      }
      if (chartOptions.aggregation && chartOptions.aggregation !== "auto") {
        chips.push(`Aggregation: ${chartOptions.aggregation}`);
      }

      ids.activeChartSummary.innerHTML = chips
        .map((chip) => `<span class="chip">${window.dataTool.escapeHtml(chip)}</span>`)
        .join("");

      const explanation = buildChartExplanation(activeChart);
      ids.chartMeaning.innerHTML = `
        <div class="meaning-panel">
          <strong>What this chart shows</strong>
          <p class="helper">${window.dataTool.escapeHtml(explanation.shows)}</p>
        </div>
        <div class="meaning-panel">
          <strong>How to read it</strong>
          <p class="helper">${window.dataTool.escapeHtml(explanation.read)}</p>
        </div>
        <div class="meaning-panel">
          <strong>Things to note</strong>
          ${explanation.notes.length
            ? `<ul class="meaning-notes">${explanation.notes.map((note) => `<li>${window.dataTool.escapeHtml(note)}</li>`).join("")}</ul>`
            : `<p class="helper">No special cautions for this chart.</p>`}
        </div>
      `;
    }

    function setActiveChart(chartId, syncForm = true) {
      state.activeChartId = chartId;
      const activeChart = getActiveChart();
      if (syncForm && activeChart) {
        populateFormFromChart(activeChart);
      }
      renderSavedCharts();
      persistState();
      if (activeChart && (!activeChart.chart_data_url || !activeChart.plot_data)) {
        ensureChartRendered(activeChart)
          .then(() => renderSavedCharts())
          .catch((error) => setStatus(error.message));
      }
    }

    function removeChart(chartId) {
      state.charts = getSavedCharts().filter((chart) => chart.id !== chartId);
      if (state.activeChartId === chartId) {
        state.activeChartId = state.charts[0]?.id || null;
      }
      renderSavedCharts();
      persistState();
      setStatus(state.charts.length ? "Chart removed from this session." : "Chart removed. No saved charts left.");
    }

    function renameActiveChart() {
      const activeChart = getActiveChart();
      const nextName = ids.chartNameInput.value.trim();
      if (!activeChart) {
        setStatus("Choose a chart first.");
        return;
      }
      if (!nextName) {
        setStatus("Enter a chart name before saving.");
        return;
      }
      activeChart.label = nextName;
      activeChart.title = nextName;
      renderSavedCharts();
      persistState();
      setStatus(`Renamed chart to ${nextName}.`);
    }

    function saveActiveChartNote() {
      const activeChart = getActiveChart();
      if (!activeChart) {
        setStatus("Choose a chart first.");
        return;
      }
      activeChart.note = ids.chartNoteInput.value.trim();
      renderSavedCharts();
      persistState();
      setStatus(activeChart.note ? "Saved note for the active chart." : "Cleared the note for the active chart.");
    }

    function duplicateActiveChart() {
      const activeChart = getActiveChart();
      if (!activeChart) {
        setStatus("Choose a chart first.");
        return;
      }
      const duplicate = {
        ...activeChart,
        id: toChartId(),
        label: `${activeChart.label || activeChart.title || "Saved chart"} copy`,
        title: `${activeChart.label || activeChart.title || "Saved chart"} copy`
      };
      const activeIndex = getSavedCharts().findIndex((chart) => chart.id === activeChart.id);
      const charts = [...getSavedCharts()];
      charts.splice(activeIndex + 1, 0, duplicate);
      state.charts = charts;
      state.activeChartId = duplicate.id;
      renderSavedCharts();
      persistState();
      setStatus("Duplicated the active chart.");
    }

    function moveActiveChart(direction) {
      const activeChart = getActiveChart();
      if (!activeChart) {
        setStatus("Choose a chart first.");
        return;
      }
      const charts = [...getSavedCharts()];
      const currentIndex = charts.findIndex((chart) => chart.id === activeChart.id);
      const targetIndex = currentIndex + direction;
      if (targetIndex < 0 || targetIndex >= charts.length) {
        setStatus(direction < 0 ? "This chart is already first." : "This chart is already last.");
        return;
      }
      const [movedChart] = charts.splice(currentIndex, 1);
      charts.splice(targetIndex, 0, movedChart);
      state.charts = charts;
      renderSavedCharts();
      persistState();
      setStatus(direction < 0 ? "Moved chart left." : "Moved chart right.");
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

    function syncChartControls(force = false) {
      const compatibility = window.dataTool.getChartCompatibility(ids.chartType.value, state.schema || {});
      const previousX = ids.xColumn.value;
      const previousRow = ids.rowColumn.value;
      const previousGroup = ids.groupColumn.value;
      const previousY = ids.yColumn.value;
      const previousSize = ids.sizeColumn.value;
      window.dataTool.populateSelect(ids.xColumn, compatibility.xColumns, false);
      window.dataTool.populateSelect(ids.rowColumn, compatibility.rowColumns || [], compatibility.rowOptional !== false);
      window.dataTool.populateSelect(ids.groupColumn, compatibility.groupColumns || [], compatibility.groupOptional !== false);
      window.dataTool.populateSelect(ids.yColumn, compatibility.yColumns, compatibility.yOptional);
      window.dataTool.populateSelect(ids.sizeColumn, compatibility.sizeColumns || [], compatibility.sizeOptional !== false);

      if (!compatibility.xColumns.includes(previousX)) {
        ids.xColumn.value = compatibility.xColumns[0] || "";
      }

      if ((compatibility.rowColumns || []).includes(previousRow)) {
        ids.rowColumn.value = previousRow;
      } else if (compatibility.rowOptional === false) {
        ids.rowColumn.value = (compatibility.rowColumns || []).find((column) => column !== ids.xColumn.value) || "";
      } else {
        ids.rowColumn.value = "";
      }

      if ((compatibility.groupColumns || []).includes(previousGroup) && previousGroup !== ids.xColumn.value) {
        ids.groupColumn.value = previousGroup;
      } else if (compatibility.groupOptional === false) {
        ids.groupColumn.value = (compatibility.groupColumns || []).find((column) => column !== ids.xColumn.value) || "";
      } else {
        ids.groupColumn.value = "";
      }

      if (compatibility.yOptional) {
        ids.yColumn.value = compatibility.yColumns.includes(previousY) ? previousY : "";
      } else if (!compatibility.yColumns.includes(previousY) || previousY === ids.xColumn.value) {
        ids.yColumn.value = compatibility.yColumns.find((column) => column !== ids.xColumn.value) || "";
      }

      if (compatibility.sizeOptional) {
        ids.sizeColumn.value = (compatibility.sizeColumns || []).includes(previousSize) ? previousSize : "";
      } else if (!(compatibility.sizeColumns || []).includes(previousSize) || previousSize === ids.xColumn.value || previousSize === ids.yColumn.value) {
        ids.sizeColumn.value = (compatibility.sizeColumns || []).find((column) => column !== ids.xColumn.value && column !== ids.yColumn.value) || "";
      }

      updateChartOptionVisibility();
      syncSuggestedTitle(force);
      setRecommendation(compatibility.hint);
    }

    function applyRecommendation(recommendation = null) {
      const chosenRecommendation = recommendation || state.recommendations?.[0] || window.dataTool.recommendChartConfig(state.schema || {}, {
        rowCount: state.shape?.rows || 0,
        analysis: state.analysis || null,
      });
      if (!chosenRecommendation) {
        return;
      }
      applyRequestPayloadToForm({
        chart_type: chosenRecommendation.chartType,
        x_column: chosenRecommendation.xColumn || "",
        y_column: chosenRecommendation.yColumn || null,
        chart_options: { ...defaultChartOptions(), ...(chosenRecommendation.chartOptions || {}) },
        title: "",
        format: ids.chartFormat.value || "png",
        note: "",
      });
      syncSuggestedTitle(true);
      setRecommendation(chosenRecommendation.message);
      renderRecommendationPanel();
      updateChartEditState();
    }

    function renderSavedCharts() {
      const charts = getSavedCharts();
      const activeChart = getActiveChart();
      ids.chartTabs.innerHTML = "";
      ids.chartGrid.innerHTML = "";
      ids.chartGrid.style.setProperty("--chart-columns", String(state.dashboardColumns || 2));

      charts.forEach((chart, index) => {
        const tab = document.createElement("div");
        tab.className = `chart-tab${chart.id === state.activeChartId ? " active" : ""}`;
        tab.innerHTML = `
          <button type="button" class="chart-tab-main">${window.dataTool.escapeHtml(chart.label || chart.title || `Chart ${index + 1}`)}</button>
          <button type="button" class="chart-tab-close" aria-label="Remove chart">&times;</button>
        `;
        tab.querySelector(".chart-tab-main").addEventListener("click", () => setActiveChart(chart.id));
        tab.querySelector(".chart-tab-close").addEventListener("click", () => removeChart(chart.id));
        ids.chartTabs.appendChild(tab);

        const card = document.createElement("article");
        card.className = `chart-card${chart.id === state.activeChartId ? " active" : ""}`;
        card.innerHTML = `
          <div class="chart-card-head">
            <div>
              <strong>${window.dataTool.escapeHtml(chart.label || chart.title || `Chart ${index + 1}`)}</strong>
              <span>${window.dataTool.escapeHtml(chart.chart_type)}${chart.y_column ? ` | ${window.dataTool.escapeHtml(chart.x_column)} vs ${window.dataTool.escapeHtml(chart.y_column)}` : ` | ${window.dataTool.escapeHtml(chart.x_column)}`}</span>
              ${chart.note ? `<p class="chart-card-note">${window.dataTool.escapeHtml(chart.note)}</p>` : ""}
            </div>
            <div class="mini-nav">
              <button type="button" class="ghost chart-card-open">Focus</button>
            </div>
          </div>
          <div class="chart-card-frame">${renderChartMarkup(chart)}</div>
        `;
        card.querySelector(".chart-card-open").addEventListener("click", () => {
          state.dashboardMode = "single";
          updateViewModeButtons();
          setActiveChart(chart.id);
        });
        card.querySelector(".chart-card-frame").addEventListener("click", () => {
          setActiveChart(chart.id);
        });
        ids.chartGrid.appendChild(card);
      });

      ids.chartLibraryMeta.textContent = charts.length
        ? `${charts.length} chart${charts.length === 1 ? "" : "s"} saved in this session.`
        : "";

      ids.chartEmpty.style.display = charts.length ? "none" : "block";
      ids.chartTabs.style.display = charts.length ? "flex" : "none";
      ids.chartLibraryActions.style.display = charts.length ? "grid" : "none";
      ids.chartFrame.style.display = charts.length && state.dashboardMode === "single" ? "grid" : "none";
      ids.chartGrid.style.display = charts.length && state.dashboardMode === "grid" ? "grid" : "none";

      if (activeChart && state.dashboardMode === "single") {
        ids.chartFrame.innerHTML = renderChartMarkup(activeChart);
        ids.chartBadge.textContent = activeChart.chart_file || activeChart.label || "Chart ready";
      } else if (charts.length && state.dashboardMode === "grid") {
        ids.chartBadge.textContent = `${charts.length} charts`;
      } else if (!activeChart) {
        ids.chartFrame.innerHTML = '<p class="empty-copy">Choose a chart and render it here.</p>';
        ids.chartBadge.textContent = "No chart yet";
      }

      ids.chartNameInput.value = activeChart?.label || activeChart?.title || "";
      ids.chartNoteInput.value = activeChart?.note || "";
      ids.chartNameInput.disabled = !activeChart;
      ids.chartNoteInput.disabled = !activeChart;
      ids.saveChartName.disabled = !activeChart;
      ids.saveChartNote.disabled = !activeChart;
      ids.duplicateChart.disabled = !activeChart;
      ids.moveChartLeft.disabled = !activeChart || getSavedCharts().findIndex((chart) => chart.id === activeChart.id) <= 0;
      ids.moveChartRight.disabled = !activeChart || getSavedCharts().findIndex((chart) => chart.id === activeChart.id) === getSavedCharts().length - 1;
      ids.removeChart.disabled = !activeChart;
      ids.exportDashboard.disabled = !charts.length;

      updateViewModeButtons();
      renderActiveChartSummary();
      renderChartFilterPanel();
      renderPreviewForActiveChart();
      ids.resetChartForm.disabled = !activeChart;
      updateChartEditState();
    }

    function renderPage() {
      ids.datasetName.textContent = state.filename || "Dataset";
      ids.datasetMeta.textContent = `${window.dataTool.formatNumber(state.shape?.rows || 0, 0)} rows and ${window.dataTool.formatNumber(state.shape?.columns || 0, 0)} columns in the prepared dataset.`;
      state.recommendations = window.dataTool.recommendChartConfigs(state.schema || {}, {
        rowCount: state.shape?.rows || 0,
        shape: state.shape || null,
        analysis: state.analysis || null,
      });
      renderTableWorkspace();
      applyRecommendation();
      if (getActiveChart()) {
        populateFormFromChart(getActiveChart());
      }
      renderSavedCharts();
      hydrateSavedCharts();
    }

    function buildChartRequestPayload() {
      const chartOptions = {
        aggregation: ids.aggregation.value,
        sort_order: ids.sortOrder.value,
        top_n: Number(ids.topN.value || 12),
        row_column: ids.rowColumn.value || null,
        group_column: ids.groupColumn.value || null,
        size_column: ids.sizeColumn.value || null,
        bins: Number(ids.bins.value || 20),
        palette: ids.palette.value,
        label_rotation: ids.labelRotation.value,
        decimal_places: Number(ids.decimalPlaces.value || 2),
        show_value_labels: ids.showValueLabels.checked
      };
      return {
        dataset_id: state.datasetId,
        dataset_state: state.datasetState,
        config: state.transformConfig || {},
        chart_type: ids.chartType.value,
        x_column: ids.xColumn.value,
        y_column: ids.yColumn.value || null,
        title: ids.chartTitle.value || null,
        format: ids.chartFormat.value,
        note: ids.chartNoteInput.value.trim() || "",
        chart_options: chartOptions
      };
    }

    function applyRequestPayloadToForm(requestPayload) {
      if (!requestPayload) return;
      ids.chartType.value = requestPayload.chart_type;
      syncChartControls(true);
      if (requestPayload.x_column && Array.from(ids.xColumn.options).some((option) => option.value === requestPayload.x_column)) {
        ids.xColumn.value = requestPayload.x_column;
      }
      if (requestPayload.chart_options?.row_column !== undefined && Array.from(ids.rowColumn.options).some((option) => option.value === requestPayload.chart_options.row_column)) {
        ids.rowColumn.value = requestPayload.chart_options.row_column || "";
      }
      if (requestPayload.chart_options?.group_column !== undefined && Array.from(ids.groupColumn.options).some((option) => option.value === requestPayload.chart_options.group_column)) {
        ids.groupColumn.value = requestPayload.chart_options.group_column || "";
      }
      if (requestPayload.y_column !== undefined && Array.from(ids.yColumn.options).some((option) => option.value === requestPayload.y_column)) {
        ids.yColumn.value = requestPayload.y_column || "";
      }
      if (requestPayload.chart_options?.size_column !== undefined && Array.from(ids.sizeColumn.options).some((option) => option.value === requestPayload.chart_options.size_column)) {
        ids.sizeColumn.value = requestPayload.chart_options.size_column || "";
      }
      ids.chartTitle.value = requestPayload.title || "";
      ids.chartFormat.value = requestPayload.format || "png";
      ids.aggregation.value = requestPayload.chart_options?.aggregation || "auto";
      ids.sortOrder.value = requestPayload.chart_options?.sort_order || "desc";
      ids.topN.value = Number(requestPayload.chart_options?.top_n || 12);
      ids.bins.value = Number(requestPayload.chart_options?.bins || 20);
      ids.palette.value = requestPayload.chart_options?.palette || "blue";
      ids.labelRotation.value = requestPayload.chart_options?.label_rotation || "auto";
      ids.decimalPlaces.value = Number(requestPayload.chart_options?.decimal_places ?? 2);
      ids.showValueLabels.checked = Boolean(requestPayload.chart_options?.show_value_labels);
      updateChartOptionVisibility();
      updateChartEditState();
    }

    function getSafeChartRequestPayload() {
      const requestPayload = buildChartRequestPayload();
      const compatibility = window.dataTool.getChartCompatibility(requestPayload.chart_type, state.schema || {});
      const recoveryNotes = [];

      if (!compatibility.xColumns.includes(requestPayload.x_column)) {
        requestPayload.x_column = compatibility.xColumns[0] || "";
        if (requestPayload.x_column) {
          recoveryNotes.push(`X column was reset to ${requestPayload.x_column}.`);
        }
      }

      if (compatibility.rowOptional === false) {
        if (!(compatibility.rowColumns || []).includes(requestPayload.chart_options.row_column) || requestPayload.chart_options.row_column === requestPayload.x_column) {
          requestPayload.chart_options.row_column = (compatibility.rowColumns || []).find((column) => column !== requestPayload.x_column) || "";
          if (requestPayload.chart_options.row_column) {
            recoveryNotes.push(`Row column was reset to ${requestPayload.chart_options.row_column}.`);
          }
        }
      } else if (!(compatibility.rowColumns || []).includes(requestPayload.chart_options.row_column || "")) {
        requestPayload.chart_options.row_column = null;
      }

      if (compatibility.groupOptional === false) {
        if (!(compatibility.groupColumns || []).includes(requestPayload.chart_options.group_column) || requestPayload.chart_options.group_column === requestPayload.x_column) {
          requestPayload.chart_options.group_column = (compatibility.groupColumns || []).find((column) => column !== requestPayload.x_column) || "";
          if (requestPayload.chart_options.group_column) {
            recoveryNotes.push(`Group column was reset to ${requestPayload.chart_options.group_column}.`);
          }
        }
      } else if (!(compatibility.groupColumns || []).includes(requestPayload.chart_options.group_column || "")) {
        requestPayload.chart_options.group_column = null;
      }

      if (compatibility.yOptional) {
        if (requestPayload.y_column && !compatibility.yColumns.includes(requestPayload.y_column)) {
          requestPayload.y_column = null;
          recoveryNotes.push("Y column was cleared because it no longer matches this chart type.");
        }
      } else if (!compatibility.yColumns.includes(requestPayload.y_column || "") || requestPayload.y_column === requestPayload.x_column) {
        requestPayload.y_column = compatibility.yColumns.find((column) => column !== requestPayload.x_column) || null;
        if (requestPayload.y_column) {
          recoveryNotes.push(`Y column was reset to ${requestPayload.y_column}.`);
        }
      }

      if (compatibility.sizeOptional) {
        if (requestPayload.chart_options.size_column && !(compatibility.sizeColumns || []).includes(requestPayload.chart_options.size_column)) {
          requestPayload.chart_options.size_column = null;
          recoveryNotes.push("Size column was cleared because it no longer matches this chart type.");
        }
      } else if (
        !(compatibility.sizeColumns || []).includes(requestPayload.chart_options.size_column || "")
        || requestPayload.chart_options.size_column === requestPayload.x_column
        || requestPayload.chart_options.size_column === requestPayload.y_column
      ) {
        requestPayload.chart_options.size_column = (compatibility.sizeColumns || []).find((column) => column !== requestPayload.x_column && column !== requestPayload.y_column) || "";
        if (requestPayload.chart_options.size_column) {
          recoveryNotes.push(`Size column was reset to ${requestPayload.chart_options.size_column}.`);
        }
      }

      if (["bar", "pie", "grouped_bar", "stacked_bar", "beeswarm"].includes(requestPayload.chart_type) && (!Number.isFinite(requestPayload.chart_options.top_n) || requestPayload.chart_options.top_n < 1)) {
        requestPayload.chart_options.top_n = 12;
      }
      if (requestPayload.chart_type === "pie" && (!Number.isFinite(requestPayload.chart_options.top_n) || requestPayload.chart_options.top_n > 12)) {
        requestPayload.chart_options.top_n = 8;
        recoveryNotes.push("Pie chart categories were limited to the top 8 groups for readability.");
      }

      if (
        !requestPayload.x_column
        || (compatibility.yOptional === false && !requestPayload.y_column)
        || (compatibility.rowOptional === false && !requestPayload.chart_options.row_column)
        || (compatibility.groupOptional === false && !requestPayload.chart_options.group_column)
        || (compatibility.sizeOptional === false && !requestPayload.chart_options.size_column)
      ) {
        const recommendation = window.dataTool.recommendChartConfig(state.schema || {});
        const fallbackPayload = {
          ...requestPayload,
          chart_type: recommendation.chartType,
          x_column: recommendation.xColumn || "",
          y_column: recommendation.yColumn || null,
          chart_options: {
            ...requestPayload.chart_options,
            row_column: null,
            group_column: null,
            size_column: null,
          },
        };
        recoveryNotes.push("The selected chart setup was incomplete, so the app switched to the recommended chart configuration.");
        applyRequestPayloadToForm(fallbackPayload);
        return { requestPayload: fallbackPayload, recoveryNotes, compatibility };
      }

      applyRequestPayloadToForm(requestPayload);
      return { requestPayload, recoveryNotes, compatibility };
    }

    function createSavedChart(payload, requestPayload) {
      const label = buildChartLabelFromPayload(requestPayload);
      return {
        ...payload,
        ...requestPayload,
        id: toChartId(),
        label,
        note: requestPayload.note || "",
        chart_options: { ...defaultChartOptions(), ...(requestPayload.chart_options || {}) },
        preview_filter: null,
        filtered_preview: null,
        filtered_preview_shape: null
      };
    }

    function updateSavedChart(existingChart, payload, requestPayload) {
      const nextAutoLabel = buildChartLabelFromPayload(requestPayload);
      const previousAutoLabel = buildChartLabelFromPayload(existingChart);
      const currentLabel = existingChart.label || "";
      const shouldRefreshLabel = !currentLabel || currentLabel === previousAutoLabel || currentLabel === (existingChart.title || "");

      return {
        ...existingChart,
        ...payload,
        ...requestPayload,
        id: existingChart.id,
        label: shouldRefreshLabel ? nextAutoLabel : currentLabel,
        note: requestPayload.note || "",
        chart_options: { ...defaultChartOptions(), ...(requestPayload.chart_options || {}) },
        preview_filter: null,
        filtered_preview: null,
        filtered_preview_shape: null
      };
    }

    function buildStoredChartPayload(chart) {
      return {
        dataset_id: state.datasetId,
        dataset_state: state.datasetState || null,
        config: state.transformConfig || {},
        chart_type: chart.chart_type,
        x_column: chart.x_column,
        y_column: chart.y_column || null,
        title: chart.title || chart.label || null,
        format: chart.format || "png",
        note: chart.note || "",
        chart_options: { ...defaultChartOptions(), ...(chart.chart_options || {}) }
      };
    }

    async function ensureChartRendered(chart) {
      if (!chart || (chart.chart_data_url && chart.plot_data)) {
        return chart;
      }
      const payload = await window.dataTool.fetchJson("/api/visualize", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(buildStoredChartPayload(chart))
      });
      chart.chart_data_url = payload.chart_data_url;
      chart.chart_file = payload.chart_file || chart.chart_file;
      chart.mime_type = payload.mime_type || chart.mime_type;
      chart.plot_data = payload.plot_data || chart.plot_data || null;
      return chart;
    }

    async function applyChartPreviewFilter(item) {
      const activeChart = getActiveChart();
      if (!activeChart) {
        setStatus("Choose a chart first.");
        return;
      }

      const filterPayload = {
        label: item.label,
        filter_label: item.filter_label || item.label,
        conditions: item.conditions || []
      };

      try {
        setStatus("Filtering the preview table from the active chart...");
        const payload = await window.dataTool.fetchJson("/api/preview", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({
            dataset_id: state.datasetId,
            dataset_state: state.datasetState,
            config: state.transformConfig || {},
            preview_filter: filterPayload
          })
        });
        activeChart.preview_filter = filterPayload;
        activeChart.filtered_preview = payload.preview || [];
        activeChart.filtered_preview_shape = payload.shape || null;
        renderChartFilterPanel();
        renderPreviewForActiveChart();
        persistState();
        setStatus(`Preview filtered to ${payload.filter_label || item.label}.`);
      } catch (error) {
        setStatus(error.message);
      }
    }

    function clearActivePreviewFilter() {
      const activeChart = getActiveChart();
      if (!activeChart || !activeChart.preview_filter) {
        setStatus("No chart-driven table filter is active.");
        return;
      }
      activeChart.preview_filter = null;
      activeChart.filtered_preview = null;
      activeChart.filtered_preview_shape = null;
      renderChartFilterPanel();
      renderPreviewForActiveChart();
      persistState();
      setStatus("Returned the preview table to the full prepared dataset view.");
    }

    async function hydrateSavedCharts() {
      if (!state || state.hydratingCharts) {
        return;
      }
      const missingCharts = getSavedCharts().filter((chart) => !chart.chart_data_url || !chart.plot_data);
      if (!missingCharts.length) {
        return;
      }
      state.hydratingCharts = true;
      setStatus("Restoring saved chart previews...");
      try {
        for (const chart of missingCharts) {
          await ensureChartRendered(chart);
        }
        renderSavedCharts();
        setStatus("Saved chart previews restored.");
      } catch (error) {
        setStatus(error.message);
      } finally {
        state.hydratingCharts = false;
      }
    }

    async function renderChart(mode = "update") {
      try {
        setStatus("Rendering chart...");
        const { requestPayload, recoveryNotes } = getSafeChartRequestPayload();
        const payload = await window.dataTool.fetchJson("/api/visualize", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(requestPayload)
        });
        const activeChart = getActiveChart();
        const shouldUpdateActive = mode === "update" && activeChart;
        const savedChart = shouldUpdateActive
          ? updateSavedChart(activeChart, payload, requestPayload)
          : createSavedChart(payload, requestPayload);

        if (shouldUpdateActive) {
          state.charts = getSavedCharts().map((chart) => chart.id === activeChart.id ? savedChart : chart);
        } else {
          state.charts = [...getSavedCharts(), savedChart];
        }
        state.activeChartId = savedChart.id;
        state.dashboardMode = state.dashboardMode || "single";
        renderSavedCharts();
        persistState();
        setStatus(
          `${shouldUpdateActive
            ? `Updated ${savedChart.label || "the active chart"} with the latest settings.`
            : `Chart created as ${payload.chart_file} and added to this session.`}${recoveryNotes.length ? ` ${recoveryNotes.join(" ")}` : ""}`
        );
      } catch (error) {
        setStatus(error.message);
      }
    }

    function resetChartFormToActive() {
      const activeChart = getActiveChart();
      if (!activeChart) {
        setStatus("Choose a chart first.");
        return;
      }
      populateFormFromChart(activeChart);
      updateChartEditState();
      setStatus("Chart form reset to the active saved chart.");
    }

    async function saveWorkspace() {
      try {
        await window.dataTool.saveWorkspaceFlow({
          state,
          lastPage: "/visualize",
          fetchJson: window.dataTool.fetchJson,
          setStatus
        });
      } catch (error) {
        setStatus(error.message);
      }
    }

    async function downloadChart() {
      const activeChart = getActiveChart();
      if (!activeChart) {
        setStatus("Create a chart first.");
        return;
      }
      try {
        const filename = await window.dataTool.downloadBinary(
          "/api/export/chart",
          {
            dataset_id: state.datasetId,
            dataset_state: state.datasetState,
            config: state.transformConfig || {},
            chart_type: activeChart.chart_type,
            x_column: activeChart.x_column,
            y_column: activeChart.y_column || null,
            title: activeChart.title || null,
            format: activeChart.format || "png",
            chart_options: activeChart.chart_options || defaultChartOptions()
          },
          activeChart.chart_file || `chart.${activeChart.format || ids.chartFormat.value}`
        );
        setStatus(`${filename} downloaded.`);
      } catch (error) {
        setStatus(error.message);
      }
    }

    async function downloadExport(endpoint, format) {
      try {
        const filename = await window.dataTool.downloadBinary(
          endpoint,
          { dataset_id: state.datasetId, dataset_state: state.datasetState, config: state.transformConfig || {}, format, charts: getSavedCharts() },
          `export.${format}`
        );
        setStatus(`${filename} downloaded.`);
      } catch (error) {
        setStatus(error.message);
      }
    }

    async function downloadDashboard() {
      try {
        const charts = getSavedCharts();
        if (!charts.length) {
          setStatus("Save at least one chart before exporting a dashboard.");
          return;
        }
        const filename = await window.dataTool.downloadBinary(
          "/api/export/dashboard",
          {
            dataset_id: state.datasetId,
            dataset_state: state.datasetState,
            config: state.transformConfig || {},
            charts,
            dashboard_columns: state.dashboardColumns || 2
          },
          "dashboard.pdf"
        );
        setStatus(`${filename} downloaded.`);
      } catch (error) {
        setStatus(error.message);
      }
    }

    ids.chartType.addEventListener("change", () => syncChartControls());
    ids.xColumn.addEventListener("change", () => {
      syncSuggestedTitle();
      updateChartEditState();
    });
    ids.rowColumn.addEventListener("change", updateChartEditState);
    ids.yColumn.addEventListener("change", updateChartEditState);
    ids.chartTitle.addEventListener("input", updateChartEditState);
    ids.chartFormat.addEventListener("change", updateChartEditState);
    ids.aggregation.addEventListener("change", updateChartEditState);
    ids.sortOrder.addEventListener("change", updateChartEditState);
    ids.topN.addEventListener("input", updateChartEditState);
    ids.bins.addEventListener("input", updateChartEditState);
    ids.palette.addEventListener("change", updateChartEditState);
    ids.labelRotation.addEventListener("change", updateChartEditState);
    ids.decimalPlaces.addEventListener("input", updateChartEditState);
    ids.showValueLabels.addEventListener("change", updateChartEditState);
    ids.chartNoteInput.addEventListener("input", updateChartEditState);
    ids.previewSearch.addEventListener("input", renderPreviewForActiveChart);
    ids.previewSortColumn.addEventListener("change", renderPreviewForActiveChart);
    ids.previewSortDirection.addEventListener("change", renderPreviewForActiveChart);
    ids.renderChart.addEventListener("click", () => renderChart("update"));
    ids.createNewChart.addEventListener("click", () => renderChart("create"));
    ids.saveWorkspaceButton.addEventListener("click", saveWorkspace);
    ids.downloadChart.addEventListener("click", downloadChart);
    ids.exportDashboard.addEventListener("click", downloadDashboard);
    ids.singleViewButton.addEventListener("click", () => {
      state.dashboardMode = "single";
      renderSavedCharts();
      persistState();
    });
    ids.gridViewButton.addEventListener("click", () => {
      state.dashboardMode = "grid";
      renderSavedCharts();
      persistState();
    });
    ids.backToGrid.addEventListener("click", () => {
      state.dashboardMode = "grid";
      renderSavedCharts();
      persistState();
      setStatus("Showing all saved charts.");
    });
    ids.gridColumns.addEventListener("change", () => {
      state.dashboardColumns = Number(ids.gridColumns.value || 2);
      renderSavedCharts();
      persistState();
    });
    document.querySelectorAll("[data-layout-preset]").forEach((button) => {
      button.addEventListener("click", () => {
        state.dashboardColumns = Number(button.dataset.layoutPreset || 2);
        state.dashboardMode = "grid";
        renderSavedCharts();
        persistState();
      });
    });
    ids.saveChartName.addEventListener("click", renameActiveChart);
    ids.saveChartNote.addEventListener("click", saveActiveChartNote);
    ids.chartNameInput.addEventListener("keydown", (event) => {
      if (event.key === "Enter") {
        event.preventDefault();
        renameActiveChart();
      }
    });
    ids.chartNoteInput.addEventListener("blur", () => {
      if (getActiveChart()) {
        saveActiveChartNote();
      }
    });
    ids.duplicateChart.addEventListener("click", duplicateActiveChart);
    ids.moveChartLeft.addEventListener("click", () => moveActiveChart(-1));
    ids.moveChartRight.addEventListener("click", () => moveActiveChart(1));
    ids.removeChart.addEventListener("click", () => {
      const activeChart = getActiveChart();
      if (activeChart) {
        removeChart(activeChart.id);
      }
    });
    ids.exportCsv.addEventListener("click", () => downloadExport("/api/export/dataset", "csv"));
    ids.exportXlsx.addEventListener("click", () => downloadExport("/api/export/dataset", "xlsx"));
    ids.exportReport.addEventListener("click", () => downloadExport("/api/export/report", "txt"));
    ids.clearPreviewFilter.addEventListener("click", clearActivePreviewFilter);
    ids.resetChartForm.addEventListener("click", resetChartFormToActive);
    ids.applyRecommendedChart.addEventListener("click", () => {
      applyRecommendation();
      setStatus("Recommended chart setup loaded into the form.");
    });

    if (state) {
      normaliseLegacyCharts();
      renderPage();
      setStatus("Prepared dataset loaded. Choose a chart and render it.");
    }
  
