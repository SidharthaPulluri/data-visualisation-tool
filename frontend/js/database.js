    const ids = {
      fileInput: document.getElementById("fileInput"),
      fileName: document.getElementById("fileName"),
      uploadButton: document.getElementById("uploadButton"),
      status: document.getElementById("status"),
      sourceType: document.getElementById("sourceType"),
      sourceObject: document.getElementById("sourceObject"),
      sourceNotes: document.getElementById("sourceNotes")
    };

    function setStatus(message) {
      ids.status.textContent = message;
    }

    function renderSelectedFile() {
      const file = ids.fileInput.files[0];
      ids.fileName.textContent = file ? file.name : "No export selected yet";
    }

    ids.uploadButton.addEventListener("click", async () => {
      const file = ids.fileInput.files[0];
      if (!file) {
      setStatus("Choose a CSV, TSV, DATA, XLSX, XLS, JSON, or ZIP export first.");
        return;
      }

      try {
        setStatus("Uploading and processing database dataset...");
        const formData = new FormData();
        formData.append("file", file);
        const payload = await window.dataTool.fetchJson("/api/upload", { method: "POST", body: formData });
        window.dataTool.saveSession({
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
          sourcePath: "database",
          sourceContext: {
            sourceType: ids.sourceType.value,
            sourceObject: ids.sourceObject.value.trim(),
            sourceNotes: ids.sourceNotes.value.trim()
          }
        });
        window.location.href = "/prepare";
      } catch (error) {
        setStatus(error.message);
      }
    });

    ids.fileInput.addEventListener("change", renderSelectedFile);
    renderSelectedFile();
  
