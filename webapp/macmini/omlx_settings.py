"""Register the models oMLX serves for batch2stream (run with .venv/bin/python, while oMLX is stopped).

Each served model is a folder in ./models: a symlink to the base model's snapshot in the HF cache, named
<base name>-<alias> so oMLX's name heuristics still see the model family. Its settings in
~/.omlx/model_settings.json give it an API alias, a LoRA adapter (applied unmerged on top of the
4-bit base, like mlx_lm.server --adapter-path), optional pinning (preloaded at start, never unloaded)
and, for Qwen 3.5, enable_thinking=false. Several aliases can share one base, so a candidate can be
benchmarked through oMLX while the live alias keeps serving.

  .venv/bin/python webapp/macmini/omlx_settings.py add --base mlx-community/Qwen2.5-Coder-7B-Instruct-4bit \
      --adapter ./adapters_7b_v6 --alias b2s-v6 --pin
  .venv/bin/python webapp/macmini/omlx_settings.py add --base mlx-community/Qwen3.5-9B-MLX-4bit \
      --adapter ./adapters_q35_9b_v7 --alias b2s-q35-v7 --no-thinking
  .venv/bin/python webapp/macmini/omlx_settings.py list
  .venv/bin/python webapp/macmini/omlx_settings.py remove --alias b2s-q35-v7

oMLX reads the file at start and may rewrite it from memory, so stop the model agent first and start it
again afterwards (deploy_model.sh does this). Format: {"version": 3, "models": {<folder>: {...}}} as in
oMLX 0.8.4 omlx/model_settings.py; fields this script does not set are kept.
"""
import argparse
import json
import os
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
MODELS_DIR = REPO / "models"
SETTINGS = Path(os.environ.get("OMLX_BASE_PATH", Path.home() / ".omlx")) / "model_settings.json"
SETTINGS_VERSION = 3


def load():
    if SETTINGS.exists():
        data = json.loads(SETTINGS.read_text())
        if data.get("version") != SETTINGS_VERSION:
            sys.exit(f"{SETTINGS} has version {data.get('version')}, expected {SETTINGS_VERSION}: "
                     "check the oMLX version before editing it")
        data.setdefault("models", {})
        return data
    return {"version": SETTINGS_VERSION, "models": {}}


def save(data):
    SETTINGS.parent.mkdir(parents=True, exist_ok=True)
    tmp = SETTINGS.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n")
    tmp.replace(SETTINGS)


def folder_for_alias(data, alias):
    return next((k for k, v in data["models"].items() if v.get("model_alias") == alias), None)


def cmd_add(args):
    from huggingface_hub import snapshot_download

    adapter = Path(args.adapter).resolve()
    if not (adapter / "adapter_config.json").is_file() or not (adapter / "adapters.safetensors").is_file():
        sys.exit(f"{adapter} needs adapter_config.json and adapters.safetensors")
    base = Path(args.base).expanduser()
    if base.is_dir():  # โฟลเดอร์ MLX ที่แปลงเอง (mlx_lm.convert) แทน HF repo
        if not (base / "config.json").is_file():
            sys.exit(f"{base} has no config.json; not an MLX model folder")
        snapshot = base.resolve()
    else:
        try:
            snapshot = Path(snapshot_download(args.base, local_files_only=True))
        except Exception as e:  # noqa: BLE001
            sys.exit(f"{args.base} is not in the HF cache ({type(e).__name__}); run: .venv/bin/hf download {args.base}")

    data = load()
    folder = f"{args.base.rstrip('/').split('/')[-1]}-{args.alias}"
    old = folder_for_alias(data, args.alias)
    if old and old != folder:
        sys.exit(f"alias {args.alias} already belongs to {old}; remove it first")

    MODELS_DIR.mkdir(exist_ok=True)
    link = MODELS_DIR / folder
    if link.is_symlink() or link.exists():
        if not link.is_symlink():
            sys.exit(f"{link} exists and is not a symlink; not touching it")
        link.unlink()
    link.symlink_to(snapshot, target_is_directory=True)

    entry = data["models"].setdefault(folder, {})
    entry.update({"model_alias": args.alias, "lora_adapter": str(adapter), "is_pinned": args.pin})
    if args.no_thinking:
        entry["enable_thinking"] = False
    else:
        entry.pop("enable_thinking", None)
    save(data)
    print(f"{args.alias}: models/{folder} -> {snapshot}")
    print(f"  adapter {adapter}, pinned={args.pin}, thinking={'off' if args.no_thinking else 'model default'}")
    print(f"  written to {SETTINGS}; restart the model agent to apply")


def cmd_remove(args):
    data = load()
    folder = folder_for_alias(data, args.alias)
    if not folder:
        sys.exit(f"no model with alias {args.alias}")
    del data["models"][folder]
    save(data)
    link = MODELS_DIR / folder
    if link.is_symlink():
        link.unlink()
    print(f"removed {args.alias} (models/{folder}); restart the model agent to apply")


def cmd_list(_args):
    data = load()
    for folder, entry in data["models"].items():
        link = MODELS_DIR / folder
        target = os.readlink(link) if link.is_symlink() else "(no symlink in models/)"
        print(f"{entry.get('model_alias', '-'):<14} pinned={entry.get('is_pinned', False)!s:<5} "
              f"thinking={entry.get('enable_thinking', 'default')!s:<7} adapter={entry.get('lora_adapter')}\n"
              f"{'':<14} models/{folder} -> {target}")


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    a = sub.add_parser("add", help="add or update a served model")
    a.add_argument("--base", required=True, help="HF repo of the base model (already downloaded) or a local MLX model folder")
    a.add_argument("--adapter", required=True, help="mlx-lm adapter folder")
    a.add_argument("--alias", required=True, help="API name, e.g. b2s-v6 (B2S_MODEL_NAME in webapp/serving.env)")
    a.add_argument("--pin", action="store_true", help="preload at start and keep loaded (the live model)")
    a.add_argument("--no-thinking", action="store_true", help="enable_thinking=false (Qwen 3.5)")
    a.set_defaults(func=cmd_add)
    r = sub.add_parser("remove", help="remove a served model")
    r.add_argument("--alias", required=True)
    r.set_defaults(func=cmd_remove)
    sub.add_parser("list", help="show served models").set_defaults(func=cmd_list)
    args = ap.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
