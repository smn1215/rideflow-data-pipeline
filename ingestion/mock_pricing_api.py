import json
import os
from pathlib import Path
from flask import Flask, jsonify, request

app = Flask(__name__)

SAMPLE_FILE = Path(__file__).parent / "pricing_api_sample.json"
with open(SAMPLE_FILE) as f:
    _data = json.load(f)

_pages_by_number = {p["page"]: p for p in _data["pages"]}


@app.route("/v1/pricing-rules", methods=["GET"])
def pricing_rules():
    page = request.args.get("page", default=1, type=int)
    page_data = _pages_by_number.get(page)

    if page_data is None:
        return jsonify({"error": f"page {page} not found"}), 404

    return jsonify(page_data)


if __name__ == "__main__":
    # 127.0.0.1 when run locally; the Docker service sets MOCK_API_HOST=0.0.0.0
    host = os.environ.get("MOCK_API_HOST", "127.0.0.1")
    print(f"Serving {len(_data['pages'])} pages from {SAMPLE_FILE.name}")
    print(f"Mock API running at http://{host}:5000/v1/pricing-rules?page=1")
    app.run(host=host, port=5000, debug=False)
