let processChunkFn = null;
let runtimeReady = false;

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function waitForProcessChunk() {
  for (let attempt = 0; attempt < 20; attempt += 1) {
    if (typeof self.processChunk === "function") {
      return self.processChunk;
    }
    await sleep(0);
  }
  throw new Error("Go/WASM runtime did not expose processChunk.");
}

async function loadRuntime() {
  importScripts("/dist/wasm_exec.js");
  if (typeof self.Go !== "function") {
    throw new Error("Go WASM support script did not define Go.");
  }

  const go = new self.Go();
  const response = await fetch("/dist/worker.wasm");
  if (!response.ok) {
    throw new Error("Failed to fetch worker.wasm.");
  }

  const source = await response.arrayBuffer();
  const result = await WebAssembly.instantiate(source, go.importObject);
  go.run(result.instance).catch((error) => {
    self.postMessage({
      type: "runtime-error",
      error: error?.message || String(error),
    });
  });

  processChunkFn = await waitForProcessChunk();
  runtimeReady = true;
  self.postMessage({ type: "ready" });
}

const runtimePromise = loadRuntime().catch((error) => {
  self.postMessage({
    type: "runtime-error",
    error: error?.message || String(error),
  });
  throw error;
});

self.onmessage = async (event) => {
  const message = event.data || {};
  if (message.type !== "compute") {
    return;
  }

  try {
    if (!runtimeReady) {
      await runtimePromise;
    }

    const result = JSON.parse(processChunkFn(message.lines || []));
    self.postMessage({
      type: "result",
      id: message.id,
      result,
    });
  } catch (error) {
    self.postMessage({
      type: "error",
      id: message.id,
      error: error?.message || String(error),
    });
  }
};
