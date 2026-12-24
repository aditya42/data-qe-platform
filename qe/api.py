import json
from pathlib import Path
from typing import Literal

from fastapi import FastAPI
from fastapi.responses import FileResponse

from .agent import run
from .rules import Batch

app = FastAPI(title="Settlement quality", version="1.0")
root = Path(__file__).resolve().parents[1]


@app.get("/", include_in_schema=False)
def dashboard():
    return FileResponse(root / "dashboard.html")


@app.get("/examples/{name}")
def example(name: Literal["valid", "incident", "over_refund"]):
    return json.loads((root / "examples" / f"{name}.json").read_text())


@app.post("/validate")
def validate(batch: Batch):
    return run(batch)
