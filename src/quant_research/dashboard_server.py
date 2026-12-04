"""Run the local dashboard API with WebSocket compression disabled."""

import os

import uvicorn


def main() -> None:
    uvicorn.run(
        "quant_research.web_dashboard:app",
        host=os.getenv("DASHBOARD_HOST", "127.0.0.1"),
        port=int(os.getenv("DASHBOARD_PORT", "8501")),
        ws_per_message_deflate=False,
    )


if __name__ == "__main__":
    main()
