#!/usr/bin/env bash
# =============================================================================
# HIS 配置接入与治理系统 · 一键复现脚本
# -----------------------------------------------------------------------------
# 用途: 拉下仓库后跑这一条脚本,跑通 cp .env → alembic upgrade → uvicorn 启动
#       → POST /changes → GET /report → 优雅退出全流程。
#
# 适用岗位:
#   - 信息科运维: 验证服务能起、审计能写、报告能导
#   - GitHub 访客: 不读 README 也能跑通最小闭环
#   - 医保办申诉岗: 验证报告导出可附进申诉材料
#
# 运行:
#   cd his-config-governance
#   bash scripts/demo.sh
#
# 退出码:
#   0 = 全程通过
#   非 0 = 任一步骤失败(脚本即停)
# =============================================================================

set -euo pipefail

# ---------------------------------------------------------------------------
# 路径与配置
# ---------------------------------------------------------------------------

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
cd "${PROJECT_DIR}"

# 颜色输出(可选;非 TTY 时退化)
if [ -t 1 ]; then
    GREEN='\033[0;32m'
    YELLOW='\033[0;33m'
    RED='\033[0;31m'
    NC='\033[0m'
else
    GREEN=''
    YELLOW=''
    RED=''
    NC=''
fi

log_step()  { printf "${GREEN}[STEP]${NC} %s\n" "$*"; }
log_info()  { printf "${YELLOW}[INFO]${NC} %s\n" "$*"; }
log_error() { printf "${RED}[FAIL]${NC} %s\n" "$*" >&2; }

# 业务参数(可被环境变量覆盖)
HOST="${HOST:-127.0.0.1}"
PORT="${PORT:-8765}"
BASE_URL="http://${HOST}:${PORT}"
TOKEN="${DEMO_TOKEN:-demo-bearer-token}"
QUALIFIED_NAME="${DEMO_QUALIFIED_NAME:-DEMO.PRICE.EXAMPLE_LIPID}"
KIND="${DEMO_KIND:-PRICE}"

LOG_DIR="${PROJECT_DIR}/logs"
mkdir -p "${LOG_DIR}"
SERVER_LOG="${LOG_DIR}/demo-server.log"
CURL_LOG="${LOG_DIR}/demo-curl.log"

# 服务启动后等待秒数
SERVER_BOOT_WAIT="${SERVER_BOOT_WAIT:-3}"

# ---------------------------------------------------------------------------
# 步骤 0: 环境自检
# ---------------------------------------------------------------------------

log_step "0/7 环境自检"
log_info "Python:  $(python3 --version 2>&1)"
log_info "Pip:     $(python3 -m pip --version 2>&1)"

if ! command -v curl >/dev/null 2>&1; then
    log_error "curl 未安装,请先安装 curl"
    exit 1
fi
log_info "curl:    $(curl --version | head -n1)"

# ---------------------------------------------------------------------------
# 步骤 1: 复制 .env.example → .env
# ---------------------------------------------------------------------------

log_step "1/7 复制环境变量"
if [ -f ".env" ]; then
    log_info ".env 已存在,跳过 cp(避免覆盖用户配置)"
else
    cp .env.example .env
    log_info "已 cp .env.example .env"
fi

# 加载 .env(允许覆盖)
# 注意:.env.example 含 `<EXAMPLE_TOKEN>` 等带尖括号的占位,
# 直接 `source` 会被 bash 当作重定向解析 —— 用 while-read 形式逐行解析 KEY=VALUE
if [ -f ".env" ]; then
    while IFS='=' read -r key value; do
        # 跳过空行 / 注释 / 无效行
        case "${key}" in
            ''|\#*) continue ;;
        esac
        # 去掉 value 可能的行内注释
        value="${value%%#*}"
        # 去掉首尾空白与外层引号
        value="$(printf '%s' "${value}" | sed -E 's/^[[:space:]]+//; s/[[:space:]]+$//; s/^["'\''"]|["'\''"]$//g')"
        # 跳过占位(`<...>` / change-me / example.* 等)
        case "${value}" in
            '<'*'|example.*'|*'change-me'*) continue ;;
        esac
        # 仅当 key 为合法变量名时才导出
        case "${key}" in
            *[!A-Za-z0-9_]*|'') continue ;;
        esac
        export "${key}=${value}"
    done < .env
fi

# DB_URL 默认值兜底(若 .env 未含)
export DB_URL="${DB_URL:-sqlite:///./data/governance.db}"
export SCHEDULER_INTERVAL_SECONDS="${SCHEDULER_INTERVAL_SECONDS:-300}"
export LOG_LEVEL="${LOG_LEVEL:-INFO}"

log_info "DB_URL=${DB_URL}"
log_info "SCHEDULER_INTERVAL_SECONDS=${SCHEDULER_INTERVAL_SECONDS}"

# ---------------------------------------------------------------------------
# 步骤 2: 数据库迁移
# ---------------------------------------------------------------------------

log_step "2/7 数据库迁移 (alembic upgrade head)"

# 包布局是 src/ —— alembic 默认 prepend_sys_path=. 找不到包;
# 通过 PYTHONPATH=src 让 env.py 能 `import his_config_governance`
export PYTHONPATH="${PROJECT_DIR}/src${PYTHONPATH:+:${PYTHONPATH}}"
log_info "PYTHONPATH=${PYTHONPATH}"

python3 -m alembic upgrade head 2>&1 | tee "${LOG_DIR}/demo-alembic.log"

# ---------------------------------------------------------------------------
# 步骤 3: 启动 uvicorn 后台
# ---------------------------------------------------------------------------

log_step "3/7 启动 HTTP 服务 (uvicorn 后台,端口 ${PORT})"

# 先清理可能残留的端口占用
if command -v lsof >/dev/null 2>&1; then
    EXISTING_PID="$(lsof -ti tcp:"${PORT}" 2>/dev/null || true)"
    if [ -n "${EXISTING_PID}" ]; then
        log_info "端口 ${PORT} 被 PID ${EXISTING_PID} 占用,先杀掉"
        kill -9 "${EXISTING_PID}" 2>/dev/null || true
        sleep 1
    fi
fi

# 启动后台 uvicorn(关闭 reload,避免脚本被 reload 干扰)
python3 -m uvicorn his_config_governance.api.app:app \
    --host "${HOST}" \
    --port "${PORT}" \
    --log-level info \
    > "${SERVER_LOG}" 2>&1 &

SERVER_PID=$!
log_info "uvicorn PID=${SERVER_PID},日志: ${SERVER_LOG}"

# 等待服务就绪(轮询根路径)
log_info "等待服务就绪(最长 ${SERVER_BOOT_WAIT}s)..."
READY=0
for i in $(seq 1 $((SERVER_BOOT_WAIT * 5))); do
    sleep 0.2
    if curl -sS -o /dev/null -w "%{http_code}" "${BASE_URL}/openapi.json" 2>/dev/null | grep -q '200'; then
        READY=1
        break
    fi
done

if [ "${READY}" -ne 1 ]; then
    log_error "服务在 ${SERVER_BOOT_WAIT}s 内未就绪,查看日志: ${SERVER_LOG}"
    kill "${SERVER_PID}" 2>/dev/null || true
    exit 1
fi
log_info "服务已就绪"

# ---------------------------------------------------------------------------
# 步骤 4: 触发一次配置变更(POST /changes)
# ---------------------------------------------------------------------------

log_step "4/7 触发一次配置变更 (POST /changes)"

# PRICE 类最小可用 payload(对齐 contracts/price_items.json)
read -r -d '' CHANGE_PAYLOAD <<EOF || true
{
  "qualified_name": "${QUALIFIED_NAME}",
  "kind": "${KIND}",
  "payload": {
    "item_code": "EXAMPLE_LIPID",
    "name": "脱敏示例-血脂四项",
    "unit_price": 68.0,
    "effective_from": "2026-08-01",
    "effective_to": "2026-12-31",
    "source": "demo-script"
  },
  "confirm": true
}
EOF

CHANGE_RESP="$(curl -sS -X POST "${BASE_URL}/changes" \
    -H "Authorization: Bearer ${TOKEN}" \
    -H "Content-Type: application/json" \
    -d "${CHANGE_PAYLOAD}" \
    -w '\nHTTP_STATUS:%{http_code}' \
    2>&1 | tee "${CURL_LOG}.changes")"

CHANGE_HTTP="$(printf '%s' "${CHANGE_RESP}" | grep -oE 'HTTP_STATUS:[0-9]+' | cut -d: -f2)"
CHANGE_BODY="$(printf '%s' "${CHANGE_RESP}" | sed 's/HTTP_STATUS:[0-9]*$//')"

log_info "POST /changes HTTP ${CHANGE_HTTP}"
log_info "响应体: ${CHANGE_BODY}"

if [ "${CHANGE_HTTP}" != "200" ]; then
    log_error "POST /changes 失败,HTTP=${CHANGE_HTTP}"
    kill "${SERVER_PID}" 2>/dev/null || true
    exit 1
fi

FINAL_STATE="$(printf '%s' "${CHANGE_BODY}" | python3 -c "import json,sys; d=json.loads(sys.stdin.read()); print(d.get('final_state',''))" 2>/dev/null || true)"
log_info "final_state = ${FINAL_STATE}"

if [ -z "${FINAL_STATE}" ]; then
    log_error "未解析到 final_state,响应异常"
    kill "${SERVER_PID}" 2>/dev/null || true
    exit 1
fi

# ---------------------------------------------------------------------------
# 步骤 5: 导出审计报告(GET /report)
# ---------------------------------------------------------------------------

log_step "5/7 导出审计报告 (GET /report,三种格式 md + json + csv)"

REPORT_RESP="$(curl -sS -G "${BASE_URL}/report" \
    -H "Authorization: Bearer ${TOKEN}" \
    --data-urlencode "qualified_name=${QUALIFIED_NAME}" \
    --data-urlencode "output_dir=${PROJECT_DIR}/docs/screenshots" \
    --data-urlencode "formats=markdown,json,csv" \
    -w '\nHTTP_STATUS:%{http_code}' \
    2>&1 | tee "${CURL_LOG}.report")"

REPORT_HTTP="$(printf '%s' "${REPORT_RESP}" | grep -oE 'HTTP_STATUS:[0-9]+' | cut -d: -f2)"
REPORT_BODY="$(printf '%s' "${REPORT_RESP}" | sed 's/HTTP_STATUS:[0-9]*$//')"

log_info "GET /report HTTP ${REPORT_HTTP}"
log_info "响应体: ${REPORT_BODY}"

if [ "${REPORT_HTTP}" != "200" ]; then
    log_error "GET /report 失败,HTTP=${REPORT_HTTP}"
    kill "${SERVER_PID}" 2>/dev/null || true
    exit 1
fi

# 校验 markdown 文件已落盘
MD_PATH="$(printf '%s' "${REPORT_BODY}" | python3 -c "import json,sys; d=json.loads(sys.stdin.read()); print(d.get('markdown_path',''))" 2>/dev/null || true)"
JSON_PATH="$(printf '%s' "${REPORT_BODY}" | python3 -c "import json,sys; d=json.loads(sys.stdin.read()); print(d.get('json_path',''))" 2>/dev/null || true)"

log_info "Markdown: ${MD_PATH}"
log_info "JSON:     ${JSON_PATH}"

if [ ! -f "${MD_PATH}" ] || [ ! -f "${JSON_PATH}" ]; then
    log_error "报告文件未落盘"
    kill "${SERVER_PID}" 2>/dev/null || true
    exit 1
fi

# 校验 5W1H 至少含一段(who/when/where/what/why/how)
if ! grep -qE '^(# |## )(审计包|5W1H|合格|合格点|合格)' "${MD_PATH}"; then
    log_info "警告: Markdown 报告未识别 5W1H 段头(可能模板更新),但文件已落盘"
fi

# ---------------------------------------------------------------------------
# 步骤 6: 查看审计链(GET /audit)
# ---------------------------------------------------------------------------

log_step "6/7 查看审计链 (GET /audit)"

AUDIT_RESP="$(curl -sS -G "${BASE_URL}/audit" \
    -H "Authorization: Bearer ${TOKEN}" \
    --data-urlencode "qualified_name=${QUALIFIED_NAME}" \
    -w '\nHTTP_STATUS:%{http_code}' \
    2>&1 | tee "${CURL_LOG}.audit")"

AUDIT_HTTP="$(printf '%s' "${AUDIT_RESP}" | grep -oE 'HTTP_STATUS:[0-9]+' | cut -d: -f2)"
log_info "GET /audit HTTP ${AUDIT_HTTP}"

if [ "${AUDIT_HTTP}" != "200" ]; then
    log_error "GET /audit 失败,HTTP=${AUDIT_HTTP}"
    kill "${SERVER_PID}" 2>/dev/null || true
    exit 1
fi

# ---------------------------------------------------------------------------
# 步骤 7: 优雅退出
# ---------------------------------------------------------------------------

log_step "7/7 优雅退出 (kill uvicorn)"
kill -TERM "${SERVER_PID}" 2>/dev/null || true
# 等最多 3 秒
for i in 1 2 3 4 5 6; do
    sleep 0.5
    if ! kill -0 "${SERVER_PID}" 2>/dev/null; then
        break
    fi
done
# 兜底 SIGKILL
kill -KILL "${SERVER_PID}" 2>/dev/null || true

# 拷贝生成的报告到 docs/screenshots/(若尚未就位)
DEMO_MD="${PROJECT_DIR}/docs/screenshots/sample_report.md"
DEMO_JSON="${PROJECT_DIR}/docs/screenshots/sample_report.json"
DEMO_SUMMARY_CSV="${PROJECT_DIR}/docs/screenshots/sample_report_summary.csv"
DEMO_AUDIT_CHAIN_CSV="${PROJECT_DIR}/docs/screenshots/sample_report_audit_chain.csv"

cp -f "${MD_PATH}" "${DEMO_MD}" 2>/dev/null || true
cp -f "${JSON_PATH}" "${DEMO_JSON}" 2>/dev/null || true

# 从响应体里解析 CSV 路径(若 formats=csv)
SUMMARY_CSV_PATH="$(printf '%s' "${REPORT_BODY}" | python3 -c "import json,sys; d=json.loads(sys.stdin.read()); print(d.get('summary_csv_path','') or '')" 2>/dev/null || true)"
AUDIT_CHAIN_CSV_PATH="$(printf '%s' "${REPORT_BODY}" | python3 -c "import json,sys; d=json.loads(sys.stdin.read()); print(d.get('audit_chain_csv_path','') or '')" 2>/dev/null || true)"

if [ -n "${SUMMARY_CSV_PATH}" ] && [ -f "${SUMMARY_CSV_PATH}" ]; then
    cp -f "${SUMMARY_CSV_PATH}" "${DEMO_SUMMARY_CSV}" 2>/dev/null || true
fi
if [ -n "${AUDIT_CHAIN_CSV_PATH}" ] && [ -f "${AUDIT_CHAIN_CSV_PATH}" ]; then
    cp -f "${AUDIT_CHAIN_CSV_PATH}" "${DEMO_AUDIT_CHAIN_CSV}" 2>/dev/null || true
fi

log_info "报告样例已同步到 ${DEMO_MD} / ${DEMO_JSON} / ${DEMO_SUMMARY_CSV} / ${DEMO_AUDIT_CHAIN_CSV}"

# 收尾提示
log_step "一键复现完成 ✅"
log_info "服务日志: ${SERVER_LOG}"
log_info "curl 日志: ${CURL_LOG}.{changes,report,audit}"
log_info "最终状态: ${FINAL_STATE}"
log_info "报告样例:"
log_info "  - ${DEMO_MD}"
log_info "  - ${DEMO_JSON}"
log_info "  - ${DEMO_SUMMARY_CSV}"
log_info "  - ${DEMO_AUDIT_CHAIN_CSV}"
echo
echo "运行 bash scripts/demo.sh 即可重放本流程。"
exit 0