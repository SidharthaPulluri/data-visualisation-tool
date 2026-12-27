    const ids = {
      fileInput: document.getElementById("fileInput"),
      fileName: document.getElementById("fileName"),
      uploadButton: document.getElementById("uploadButton"),
      status: document.getElementById("status"),
      sessionSummary: document.getElementById("sessionSummary"),
      clearButton: document.getElementById("clearButton"),
      resumeButton: document.getElementById("resumeButton"),
      workspaceList: document.getElementById("workspaceList")
    };

    function setStatus(message) {
      ids.status.textContent = message;
    }

    function renderSelectedFile() {
      const files = Array.from(ids.fileInput.files || []);
      if (!files.length) {
        ids.fileName.textContent = "No files selected yet";
        return;
      }
      ids.fileName.textContent = files.length === 1
        ? files[0].name
        : `${files.length} files selected`;
    }

    function renderSessionSummary() {
      const session = window.dataTool.loadSession();
      if (!session) {
        ids.sessionSummary.textContent = "No saved dataset session yet.";
        ids.resumeButton.setAttribute("aria-disabled", "true");
        ids.resumeButton.setAttribute("tabindex", "-1");
        ids.resumeButton.href = "#";
        ids.resumeButton.style.pointerEvents = "none";
        ids.resumeButton.style.opacity = "0.5";
        return;
      }
      ids.resumeButton.removeAttribute("aria-disabled");
      ids.resumeButton.removeAttribute("tabindex");
      ids.resumeButton.style.pointerEvents = "";
      ids.resumeButton.style.opacity = "";
      ids.resumeButton.href = session.lastPage || "/prepare";
      const tableCount = Array.isArray(session.tables) ? session.tables.length : 0;
      ids.sessionSummary.innerHTML = `
        <span class="file-pill">${window.dataTool.escapeHtml(session.filename || "dataset")}</span>
        <p class="helper">Last saved shape: ${window.dataTool.formatNumber(session.shape?.rows || 0, 0)} rows and ${window.dataTool.formatNumber(session.shape?.columns || 0, 0)} columns${tableCount > 1 ? ` • ${window.dataTool.formatNumber(tableCount, 0)} tables in workspace` : ""}.</p>
      `;
    }

    function renderWorkspaceList() {
      const workspaces = window.dataTool.loadWorkspaces();
      if (!workspaces.length) {
        ids.workspaceList.innerHTML = '<div class="empty-copy">No saved workspaces yet.</div>';
        return;
      }

      ids.workspaceList.innerHTML = workspaces.map((workspace) => `
        <article class="workspace-card">
          <div>
            <strong>${window.dataTool.escapeHtml(workspace.name || "Saved workspace")}</strong>
            <p class="helper">${window.dataTool.escapeHtml(workspace.filename || "dataset")} • ${window.dataTool.formatNumber(workspace.shape?.rows || 0, 0)} rows • ${window.dataTool.formatNumber(workspace.shape?.columns || 0, 0)} columns</p>
            <span class="workspace-time">Saved ${new Date(workspace.savedAt).toLocaleString()}</span>
          </div>
          <div class="mini-nav workspace-actions-inline">
            <button type="button" class="ghost" data-open-workspace="${workspace.id}">Open</button>
            <button type="button" class="ghost" data-delete-workspace="${workspace.id}">Delete</button>
          </div>
        </article>
      `).join("");

      ids.workspaceList.querySelectorAll("[data-open-workspace]").forEach((button) => {
        button.addEventListener("click", () => {
          const workspace = window.dataTool.getWorkspace(button.dataset.openWorkspace);
          if (!workspace) {
            setStatus("That saved workspace is no longer available.");
            renderWorkspaceList();
            return;
          }
          window.dataTool.saveSession({ ...workspace.session, lastPage: workspace.lastPage || "/prepare" });
          window.location.href = workspace.lastPage || "/prepare";
        });
      });

      ids.workspaceList.querySelectorAll("[data-delete-workspace]").forEach((button) => {
        button.addEventListener("click", () => {
          window.dataTool.deleteWorkspace(button.dataset.deleteWorkspace);
          renderWorkspaceList();
          setStatus("Saved workspace removed.");
        });
      });
    }

    async function uploadSingleFile(file) {
      const formData = new FormData();
      formData.append("file", file);
      const payload = await window.dataTool.fetchJson("/api/upload", { method: "POST", body: formData });
      return {
        id: `table_${Date.now()}_${Math.random().toString(36).slice(2, 8)}`,
        datasetId: payload.dataset_id,
        datasetState: payload.dataset_state,
        filename: payload.filename,
        shape: payload.shape,
        schema: payload.schema,
        preview: payload.preview,
        analysis: payload.analysis,
        transformConfig: {},
        transformHistory: [{ label: "Original cleaned view", config: {} }],
        transformHistoryIndex: 0,
        chartConfig: null,
        charts: [],
        activeChartId: null,
        dashboardMode: "single",
        dashboardColumns: 2
      };
    }

    ids.uploadButton.addEventListener("click", async () => {
      const files = Array.from(ids.fileInput.files || []);
      if (!files.length) {
      setStatus("Choose a CSV, TSV, DATA, XLSX, XLS, JSON, or ZIP file first.");
        return;
      }

      try {
        setStatus(files.length === 1 ? "Uploading and processing dataset..." : `Uploading and processing ${files.length} files...`);
        const tables = [];
        const failures = [];
        for (const file of files) {
          try {
            const table = await uploadSingleFile(file);
            tables.push(table);
          } catch (error) {
            failures.push(`${file.name}: ${error.message}`);
          }
        }

        if (!tables.length) {
          setStatus(failures[0] || "None of the selected files could be parsed.");
          return;
        }

        const session = window.dataTool.createMultiTableSession(tables);
        if (failures.length) {
          session.lastUploadWarnings = failures;
        }
        window.dataTool.saveSession(session);
        window.location.href = "/prepare";
      } catch (error) {
        setStatus(error.message);
      }
    });

    ids.clearButton.addEventListener("click", () => {
      window.dataTool.clearSession();
      renderSessionSummary();
      setStatus("Saved browser session cleared.");
    });

    ids.fileInput.addEventListener("change", renderSelectedFile);

    renderSessionSummary();
    renderWorkspaceList();
    renderSelectedFile();
  
