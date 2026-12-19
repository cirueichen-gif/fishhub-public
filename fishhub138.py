#!/usr/bin/env python3
"""FishHub #40 standalone loopback host CLI (Step 138).

Run from a clean extract: python fishhub138.py --help
No OpenMausBot, Home or test class is required.
"""
import argparse
import json
import signal
import sys
import threading

from live_model74 import _safe_redact
from model_security136 import ModelEndpointDenied136
from provider_host145 import (
    DEFAULT_BACKOFF_SECONDS,
    DEFAULT_COOLDOWN_SECONDS,
    DEFAULT_MAX_BACKOFF_SECONDS,
    DEFAULT_MAX_RETRIES,
    DEFAULT_TIMEOUT_SECONDS,
)
from startup89 import StoreSchemaError, WorkspaceBusy
from fishhub_standalone138 import (
    ADMIN_TOKEN_ENV,
    DEFAULT_STOP_TIMEOUT,
    FISHHUB_VERSION,
    check_data_dir,
    initialize_data_dir,
    read_admin_token_from_env,
    read_owner_passphrase,
    serve_data_dir,
    set_bot_model_data,
    set_owner_passphrase_data,
    status_data_dir,
    stop_data_dir,
)


def _force_utf8_stdio():
    for stream in (sys.stdin, sys.stdout, sys.stderr):
        if stream is not None and hasattr(stream, "reconfigure"):
            try:
                stream.reconfigure(encoding="utf-8", errors="strict")
            except Exception:
                pass


def _safe_message(value):
    text = _safe_redact(str(value))
    try:
        text.encode("utf-8")
    except UnicodeEncodeError:
        text = text.encode("utf-8", "replace").decode("utf-8")
    return text[:300]


def _emit(payload):
    print(json.dumps(payload, ensure_ascii=False, sort_keys=True), flush=True)


def _fail(code, message, exit_code):
    sys.stderr.write(json.dumps(
        {"ok": False, "error": _safe_message(message), "code": code},
        ensure_ascii=False, sort_keys=True) + "\n")
    sys.stderr.flush()
    return exit_code


def _parser():
    parser = argparse.ArgumentParser(
        prog="fishhub138.py",
        description="FishHub #40 無前端獨立本機宿主（僅監聽 127.0.0.1）")
    parser.add_argument("--version", action="version", version=FISHHUB_VERSION)
    sub = parser.add_subparsers(dest="command", required=True)

    init = sub.add_parser("init", help="在全新隔離資料目錄初始化宿主與主人")
    init.add_argument("--data-dir", required=True)
    init.add_argument("--workspace", required=True)
    init.add_argument("--owner-id", required=True)
    init.add_argument("--owner-name", required=True)
    init.add_argument("--bot-id", required=True)
    init.add_argument("--bot-name", required=True)
    init.add_argument("--bot-model", action="append", default=[],
                      help="每個 bot 的模型設定，格式 BOT_ID=PROFILE_ID，可重複指定")
    init.add_argument("--extra-bot", action="append", default=[],
                      help="額外設定的 bot，格式 ID=顯示名稱，可重複指定")
    init.add_argument("--second-bot-id", default=None,
                      help="第二個 bot 的 id（需同時指定 --second-bot-name）")
    init.add_argument("--second-bot-name", default=None,
                      help="第二個 bot 的顯示名稱")
    init.add_argument("--models", default=None,
                      help="模型設定 JSON 檔案（只含端點與 env: 金鑰引用）；省略時使用離線假模型，不連外")
    init.add_argument("--no-stream", action="store_true",
                      help="停用供應商 SSE 串流，改用一般 JSON 回應")
    init.add_argument("--max-retries", type=int,
                      default=DEFAULT_MAX_RETRIES,
                      help="每個供應商設定失敗後的重試上限（0-8，預設 2）")
    init.add_argument("--backoff-seconds", type=float,
                      default=DEFAULT_BACKOFF_SECONDS,
                      help="重試退避起始秒數（預設 0.25）")
    init.add_argument("--max-backoff-seconds", type=float,
                      default=DEFAULT_MAX_BACKOFF_SECONDS,
                      help="重試退避上限秒數（預設 4.0）")
    init.add_argument("--model-timeout", type=float,
                      default=DEFAULT_TIMEOUT_SECONDS,
                      help="單次模型 HTTP 呼叫逾時秒數（0.05-600，預設 15）")
    init.add_argument("--cooldown-seconds", type=float,
                      default=DEFAULT_COOLDOWN_SECONDS,
                      help="重試耗盡後的供應商冷卻秒數（預設 30）")
    init.add_argument("--port", type=int, default=0,
                      help="本機 port，0 表示自動挑選（預設 0）")
    init.add_argument("--allow-remote", action="store_true",
                      help="明確允許遠端模型端點（仍需 --allow-destination）")
    init.add_argument("--allow-destination", action="append", default=[],
                      help="允許的 HTTPS 目的地，可重複指定")
    init.add_argument("--memory-source", default=None,
                      help="可選掛載的本地唯讀記憶來源 SQLite（預設關閉）")
    init.add_argument("--attachments", action="store_true",
                      help="在隔離資料目錄內啟用受權附件工具（預設關閉）")
    init.add_argument("--memory-write", action="store_true",
                      help="在隔離資料目錄內啟用記憶寫入工具與主人審核提案（預設關閉）")
    init.add_argument("--mcp", action="store_true",
                      help="在隔離資料目錄內啟用 MCP stdio 掛載（預設關閉）")
    init.add_argument("--shell", action="store_true",
                      help="在隔離資料目錄內啟用工作區 shell_run 掛載（預設關閉）")
    init.add_argument("--fs", action="store_true",
                      help="在隔離資料目錄內啟用工作區檔案工具掛載（預設關閉）")
    init.add_argument("--context-condenser", action="store_true",
                      help="在隔離資料目錄內啟用長對話摘要壓縮（預設關閉）")
    init.add_argument("--calendar-config", default=None,
                      help="可選的唯讀行事曆設定 JSON 檔（僅本機 loopback 端點與 env: 憑證引用；預設關閉）")
    init.add_argument("--push-webhook", default=None,
                      help="啟用本機假 webhook 通知推播（僅允許 loopback http://，預設關閉）")
    init.add_argument("--push-quiet-timezone", default="Asia/Taipei",
                      help="推播勿擾時段 IANA 時區（預設 Asia/Taipei）")
    init.add_argument("--push-quiet-start", default=None,
                      help="推播勿擾開始時間 HH:MM（需搭配結束時間）")
    init.add_argument("--push-quiet-end", default=None,
                      help="推播勿擾結束時間 HH:MM（需搭配開始時間）")
    init.add_argument("--push-max-attempts", type=int, default=3,
                      help="推播失敗重試總次數上限（1-8，預設 3）")
    init.add_argument("--push-backoff-seconds", type=float, default=1.0,
                      help="推播重試退避起始秒數（預設 1）")
    init.add_argument("--push-max-backoff-seconds", type=float, default=30.0,
                      help="推播重試退避上限秒數（預設 30）")
    init.add_argument("--push-timeout-seconds", type=float, default=3.0,
                      help="單次推播 webhook 逾時秒數（預設 3）")

    owner = sub.add_parser("owner-init", help="以隱藏輸入設定或更新主人通關密語")
    owner.add_argument("--data-dir", required=True)

    check = sub.add_parser("check", help="檢查設定、資料庫結構、主人登入與模型政策")
    check.add_argument("--data-dir", required=True)

    status = sub.add_parser("status", help="查看宿主執行狀態（不啟動服務）")
    status.add_argument("--data-dir", required=True)

    start = sub.add_parser("start", help="啟動本機宿主並在前景等待正常停止")
    start.add_argument("--data-dir", required=True)
    start.add_argument("--port", type=int, default=None,
                       help="覆蓋設定檔 port（僅本次執行）")
    start.add_argument("--no-stdin-control", action="store_true",
                       help="不要從標準輸入讀取 stop 指令（改用訊號或 CLI stop）")
    start.add_argument("--memory-source", default=None,
                       help="本次啟動覆蓋或掛載的本地唯讀記憶來源 SQLite（預設沿用設定或關閉）")
    start.add_argument("--attachments", action="store_true",
                       help="本次啟動啟用隔離資料目錄內受權附件工具（預設沿用設定或關閉）")
    start.add_argument("--memory-write", action="store_true",
                       help="本次啟動啟用隔離資料目錄內記憶寫入工具（需初始化過或自動建立隔離儲存）")

    supervise = sub.add_parser(
        "supervise", help="前景監管子程序（健康檢查、有限退避重啟、日誌輪替；不註冊系統服務）")
    supervise.add_argument("--data-dir", required=True)
    supervise.add_argument("--max-restarts", type=int, default=None,
                           help="連續崩潰後最多重啟次數（0-20，預設 5）")
    supervise.add_argument("--backoff-seconds", type=float, default=None,
                           help="首次重啟退避秒數（預設 1.0）")
    supervise.add_argument("--max-backoff-seconds", type=float, default=None,
                           help="重啟退避上限秒數（預設 30.0）")
    supervise.add_argument("--stable-seconds", type=float, default=None,
                           help="子程序健康存活達此秒數後重設連續崩潰計數（預設 60）")
    supervise.add_argument("--health-interval", type=float, default=None,
                           help="健康檢查間隔秒數（預設 5.0）")
    supervise.add_argument("--health-timeout", type=float, default=None,
                           help="健康檢查逾時秒數（預設 2.0）")
    supervise.add_argument("--health-failures", type=int, default=None,
                           dest="health_failure_threshold",
                           help="連續健康檢查失敗幾次後觸發重啟（預設 3）")
    supervise.add_argument("--startup-timeout", type=float, default=None,
                           help="子程序啟動就緒逾時秒數（預設 20.0）")
    supervise.add_argument("--stop-timeout", type=float, default=None,
                           help="正常停止等待秒數（預設 15.0）")
    supervise.add_argument("--log-max-bytes", type=int, default=None,
                           help="監督日誌單檔位元組上限（預設 524288）")
    supervise.add_argument("--log-backups", type=int, default=None,
                           help="監督日誌保留備份數（預設 3）")

    stop = sub.add_parser("stop", help="請執行中的宿主正常停止並等待完成")
    stop.add_argument("--data-dir", required=True)
    stop.add_argument("--timeout", type=float, default=DEFAULT_STOP_TIMEOUT)

    bot_model = sub.add_parser(
        "set-bot-model", help="由可信主人設定檔更新某一 bot 的模型設定（需先停止）")
    bot_model.add_argument("--data-dir", required=True)
    bot_model.add_argument("--bot-id", required=True)
    group = bot_model.add_mutually_exclusive_group(required=True)
    group.add_argument("--model-profile", default=None,
                       help="設定為指定模型設定檔 id")
    group.add_argument("--clear", action="store_true",
                       help="清除設定，回到全宿主預設相容路由")

    sub.add_parser("self-test", help="執行一鍵離線自測（獨立程序＋假模型）")
    return parser


def _start_cli(args):
    stop_event = threading.Event()
    if not args.no_stdin_control and sys.stdin is not None:
        def _read_control():
            try:
                for line in sys.stdin:
                    if line.strip().lower() in ("stop", "quit", "exit"):
                        stop_event.set()
                        break
            except Exception:
                pass
        threading.Thread(target=_read_control, daemon=True,
                         name="FishHub138-StdinControl").start()

    def _handle_signal(signum, frame):
        stop_event.set()

    for name in ("SIGINT", "SIGTERM", "SIGBREAK"):
        sig = getattr(signal, name, None)
        if sig is not None:
            try:
                signal.signal(sig, _handle_signal)
            except Exception:
                pass

    admin_token = read_admin_token_from_env()

    def _on_started(info):
        _emit(info)

    def _on_stopped(info):
        _emit(info)

    serve_data_dir(
        args.data_dir,
        port_override=args.port,
        stop_event=stop_event,
        admin_token=admin_token,
        on_started=_on_started,
        on_stopped=_on_stopped,
        memory_source=args.memory_source,
        attachments=True if args.attachments else None,
        memory_write=True if args.memory_write else None,
    )
    return 0


def _parse_extra_bots(raw_items, second_id, second_name):
    if (second_id is None) != (second_name is None):
        raise ValueError("second bot id and name must be supplied together")
    extras = []
    if second_id is not None:
        extras.append({"id": second_id, "name": second_name})
    for raw in raw_items or []:
        if type(raw) is not str:
            raise ValueError("invalid extra bot")
        if "=" in raw:
            ident, name = raw.split("=", 1)
        elif ":" in raw:
            ident, name = raw.split(":", 1)
        else:
            raise ValueError("invalid extra bot (use ID=NAME)")
        if not ident.strip() or not name.strip():
            raise ValueError("invalid extra bot (use ID=NAME)")
        extras.append({"id": ident.strip(), "name": name.strip()})
    return extras


def _parse_bot_models(raw_items):
    models = {}
    for raw in raw_items or []:
        if type(raw) is not str or "=" not in raw:
            raise ValueError("invalid bot model (use BOT_ID=PROFILE_ID)")
        bot_id, profile_id = raw.split("=", 1)
        bot_id, profile_id = bot_id.strip(), profile_id.strip()
        if not bot_id or not profile_id:
            raise ValueError("invalid bot model (use BOT_ID=PROFILE_ID)")
        if bot_id in models:
            raise ValueError("duplicate bot model")
        models[bot_id] = profile_id
    return models


def main(argv=None):
    _force_utf8_stdio()
    parser = _parser()
    args = parser.parse_args(argv)
    try:
        if args.command == "init":
            passphrase = read_owner_passphrase()
            push_cfg = None
            if args.push_webhook is not None:
                if ((args.push_quiet_start is None)
                        != (args.push_quiet_end is None)):
                    raise ValueError(
                        "push quiet start and end must be supplied together")
                push_cfg = {
                    "enabled": True,
                    "channel": "fake-webhook",
                    "url": args.push_webhook,
                    "maxAttempts": args.push_max_attempts,
                    "backoffSeconds": args.push_backoff_seconds,
                    "maxBackoffSeconds": args.push_max_backoff_seconds,
                    "timeoutSeconds": args.push_timeout_seconds,
                    "quietHours": None,
                }
                if args.push_quiet_start is not None:
                    push_cfg["quietHours"] = {
                        "timeZone": args.push_quiet_timezone,
                        "start": args.push_quiet_start,
                        "end": args.push_quiet_end,
                    }
            elif (args.push_quiet_start is not None
                    or args.push_quiet_end is not None):
                raise ValueError("push quiet hours require --push-webhook")
            result = initialize_data_dir(
                data_dir=args.data_dir,
                workspace=args.workspace,
                owner_id=args.owner_id,
                owner_name=args.owner_name,
                bot_id=args.bot_id,
                bot_name=args.bot_name,
                models_path=args.models,
                passphrase=passphrase,
                port=args.port,
                allow_remote=args.allow_remote,
                allowed_remote_destinations=args.allow_destination,
                extra_bots=_parse_extra_bots(
                    args.extra_bot, args.second_bot_id,
                    args.second_bot_name),
                bot_models=_parse_bot_models(args.bot_model),
                memory_source=args.memory_source,
                attachments=args.attachments,
                memory_write=args.memory_write,
                mcp=args.mcp,
                shell=args.shell,
                fs=args.fs,
                context_condenser=args.context_condenser,
                calendar_config=args.calendar_config,
                provider_stream=(not args.no_stream),
                provider_max_retries=args.max_retries,
                provider_backoff_seconds=args.backoff_seconds,
                provider_max_backoff_seconds=args.max_backoff_seconds,
                provider_timeout_seconds=args.model_timeout,
                provider_cooldown_seconds=args.cooldown_seconds,
                push=push_cfg,
            )
            _emit(result)
            return 0
        if args.command == "owner-init":
            passphrase = read_owner_passphrase()
            _emit(set_owner_passphrase_data(args.data_dir, passphrase))
            return 0
        if args.command == "check":
            _emit(check_data_dir(args.data_dir))
            return 0
        if args.command == "status":
            _emit(status_data_dir(args.data_dir))
            return 0
        if args.command == "stop":
            _emit(stop_data_dir(args.data_dir, timeout=args.timeout))
            return 0
        if args.command == "set-bot-model":
            profile = None if args.clear else args.model_profile
            _emit(set_bot_model_data(args.data_dir, args.bot_id, profile))
            return 0
        if args.command == "start":
            return _start_cli(args)
        if args.command == "supervise":
            import supervisor149
            return supervisor149.run_cli149(args)
        if args.command == "self-test":
            import selftest138
            return selftest138.main()
        return _fail("INVALID_COMMAND", "invalid command", 2)
    except WorkspaceBusy:
        return _fail("WORKSPACE_BUSY", "workspace busy", 3)
    except StoreSchemaError as exc:
        return _fail("STORE_SCHEMA", _safe_message(exc), 5)
    except TimeoutError:
        return _fail("STOP_TIMEOUT", "stop request timed out", 4)
    except ModelEndpointDenied136 as exc:
        return _fail("MODEL_POLICY", exc.code, 2)
    except ValueError as exc:
        return _fail("INVALID_CONFIG", _safe_message(exc), 2)
    except KeyboardInterrupt:
        return 130
    except Exception as exc:
        return _fail("STARTUP_FAILED", _safe_message(exc), 1)


if __name__ == "__main__":
    sys.exit(main())
