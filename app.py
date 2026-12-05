import os
import re
import secrets
import threading
import time
import urllib.error
import urllib.request
from functools import wraps
from pathlib import Path

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from werkzeug.security import check_password_hash, generate_password_hash
from flask import Flask, jsonify, request, session, send_from_directory

BASE_DIR = Path(__file__).resolve().parent
app = Flask(__name__)
app.secret_key = os.environ.get("SECRET_KEY") or secrets.token_hex(32)
app.config.update(
    SESSION_COOKIE_HTTPONLY=True,
    SESSION_COOKIE_SAMESITE="Lax",
    SESSION_COOKIE_SECURE=os.environ.get("COOKIE_SECURE", "true").lower() == "true",
    MAX_CONTENT_LENGTH=25 * 1024 * 1024,
)


def db():
    url = os.environ.get("DATABASE_URL", "").strip()
    if not url:
        raise RuntimeError(
            "DATABASE_URL não configurada. Crie um PostgreSQL no Render e conecte-o ao Web Service."
        )
    if url.startswith("postgres://"):
        url = "postgresql://" + url[len("postgres://"):]
    return psycopg.connect(url, row_factory=dict_row, connect_timeout=10)


def init_db():
    with db() as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS datasets (
                name TEXT PRIMARY KEY,
                payload JSONB NOT NULL,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS users (
                id SERIAL PRIMARY KEY,
                name TEXT NOT NULL,
                age INTEGER NOT NULL,
                address TEXT NOT NULL,
                email TEXT NOT NULL,
                phone TEXT NOT NULL,
                login TEXT NOT NULL,
                password_hash TEXT NOT NULL,
                role TEXT NOT NULL DEFAULT 'user',
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
        """)
        conn.execute("CREATE UNIQUE INDEX IF NOT EXISTS users_login_uq ON users (LOWER(login))")
        conn.execute("CREATE UNIQUE INDEX IF NOT EXISTS users_email_uq ON users (LOWER(email))")
        conn.execute("""
            CREATE TABLE IF NOT EXISTS cms_content (
                element_id TEXT PRIMARY KEY,
                value TEXT NOT NULL,
                updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
        """)


# ============================================================
# KEEP ALIVE - RENDER (HTTP) E NEON (POSTGRESQL)
# ============================================================
# Os intervalos abaixo são informados em MINUTOS no Environment.
# A rotina roda em uma thread daemon e não bloqueia as rotas Flask.

_keep_alive_thread = None
_keep_alive_start_lock = threading.Lock()
_keep_alive_stop = threading.Event()


def _env_bool(name, default=False):
    """Interpreta valores booleanos definidos no Environment."""
    value = os.environ.get(name)
    if value is None:
        return default
    return value.strip().lower() in ("1", "true", "yes", "on", "sim")


def _env_number(name, default, minimum=1):
    """Lê um número do Environment sem derrubar a aplicação por valor inválido."""
    try:
        return max(minimum, float(os.environ.get(name, default)))
    except (TypeError, ValueError):
        app.logger.warning("Valor inválido em %s; usando padrão %s.", name, default)
        return max(minimum, float(default))


def _keep_alive_db():
    """Executa uma consulta leve para manter o compute do Neon ativo."""
    try:
        with db() as conn:
            conn.execute("SELECT 1")
        app.logger.info("Keep-alive Neon: conexão PostgreSQL verificada com sucesso.")
        return True
    except Exception:
        app.logger.exception("Keep-alive Neon: não foi possível verificar o PostgreSQL.")
        return False


def _keep_alive_http(url, timeout):
    """Faz uma chamada HTTP ao endpoint configurado para manter o Render ativo."""
    if not url:
        app.logger.warning(
            "Keep-alive Render habilitado, mas KEEP_ALIVE_URL não foi configurada."
        )
        return False

    if not url.lower().startswith(("https://", "http://")):
        app.logger.error("KEEP_ALIVE_URL inválida: informe uma URL HTTP ou HTTPS.")
        return False

    request_http = urllib.request.Request(
        url,
        headers={"User-Agent": "ComMap-TEC-KeepAlive/1.0"},
        method="GET",
    )

    try:
        with urllib.request.urlopen(request_http, timeout=timeout) as response:
            status = response.getcode()
            if 200 <= status < 300:
                app.logger.info("Keep-alive Render: endpoint respondeu HTTP %s.", status)
                return True
            app.logger.warning("Keep-alive Render: endpoint respondeu HTTP %s.", status)
            return False
    except (urllib.error.URLError, TimeoutError, OSError):
        app.logger.exception("Keep-alive Render: falha ao acessar KEEP_ALIVE_URL.")
        return False


def _keep_alive_worker():
    """Executa as verificações em intervalos independentes e continua após falhas."""
    render_enabled = _env_bool("KEEP_ALIVE_ENABLED", False)
    db_enabled = _env_bool("KEEP_ALIVE_DB_ENABLED", False)

    render_interval = _env_number("KEEP_ALIVE_INTERVAL", 10) * 60
    db_interval = _env_number("KEEP_ALIVE_DB_INTERVAL", 4) * 60
    timeout = _env_number("KEEP_ALIVE_TIMEOUT", 2)
    keep_alive_url = os.environ.get("KEEP_ALIVE_URL", "").strip()

    if not render_enabled and not db_enabled:
        app.logger.info("Keep-alive desativado: nenhuma rotina será iniciada.")
        return

    app.logger.info(
        "Keep-alive iniciado | Render=%s (%.0f min) | Neon=%s (%.0f min) | timeout=%.0f s",
        render_enabled,
        render_interval / 60,
        db_enabled,
        db_interval / 60,
        timeout,
    )

    # Primeira verificação imediata; depois cada serviço segue seu próprio intervalo.
    next_render_check = time.monotonic()
    next_db_check = time.monotonic()

    while not _keep_alive_stop.is_set():
        now = time.monotonic()

        if render_enabled and now >= next_render_check:
            _keep_alive_http(keep_alive_url, timeout)
            next_render_check = time.monotonic() + render_interval

        if db_enabled and now >= next_db_check:
            _keep_alive_db()
            next_db_check = time.monotonic() + db_interval

        # Aguarda pouco tempo para responder ao encerramento do processo sem busy-loop.
        _keep_alive_stop.wait(5)


def start_keep_alive():
    """Inicia no máximo uma thread de keep-alive por processo Flask."""
    global _keep_alive_thread

    if not (
        _env_bool("KEEP_ALIVE_ENABLED", False)
        or _env_bool("KEEP_ALIVE_DB_ENABLED", False)
    ):
        app.logger.info("Keep-alive não habilitado no Environment.")
        return

    with _keep_alive_start_lock:
        if _keep_alive_thread is not None and _keep_alive_thread.is_alive():
            return

        _keep_alive_stop.clear()
        _keep_alive_thread = threading.Thread(
            target=_keep_alive_worker,
            name="commap-keep-alive",
            daemon=True,
        )
        _keep_alive_thread.start()


def admin_required(fn):
    @wraps(fn)
    def wrapper(*args, **kwargs):
        if not session.get("is_admin"):
            return jsonify(error="Sessão administrativa inválida. Entre novamente."), 401
        return fn(*args, **kwargs)
    return wrapper


def login_required(fn):
    @wraps(fn)
    def wrapper(*args, **kwargs):
        if session.get("role") not in ("admin", "user"):
            return jsonify(error="Entre na sua conta para ver os dados."), 401
        return fn(*args, **kwargs)
    return wrapper


@app.get("/")
def index():
    return send_from_directory(BASE_DIR, "index.html")


@app.get("/healthz")
def healthz():
    """
    Verificação simples de vida (liveness).
    Não consulta o PostgreSQL para que o Render consiga verificar
    se o processo Flask está respondendo, mesmo durante uma falha do banco.
    """
    return jsonify(status="ok"), 200


@app.get("/health")
def health():
    """
    Verificação completa: confirma também a conexão com o PostgreSQL.
    """
    try:
        with db() as conn:
            conn.execute("SELECT 1")
        return jsonify(status="ok", database="connected"), 200
    except Exception:
        app.logger.exception("Health check/PostgreSQL falhou")
        return jsonify(status="error", database="unavailable"), 503


EMAIL_RE = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
LOGIN_RE = re.compile(r"^[A-Za-z0-9_.\-]{3,40}$")


@app.post("/api/register")
def register():
    body = request.get_json(silent=True) or {}
    name = str(body.get("name", "")).strip()
    address = str(body.get("address", "")).strip()
    email = str(body.get("email", "")).strip()
    phone = str(body.get("phone", "")).strip()
    login_name = str(body.get("login", "")).strip()
    password = str(body.get("password", ""))
    try:
        age = int(body.get("age"))
    except (TypeError, ValueError):
        age = 0
    if not (2 <= len(name) <= 120):
        return jsonify(error="Informe seu nome completo."), 400
    if not (1 <= age <= 120):
        return jsonify(error="Informe uma idade válida."), 400
    if not (3 <= len(address) <= 300):
        return jsonify(error="Informe seu endereço."), 400
    if len(email) > 200 or not EMAIL_RE.match(email):
        return jsonify(error="Informe um e-mail válido."), 400
    if len(re.sub(r"\D", "", phone)) < 6 or len(phone) > 30:
        return jsonify(error="Informe um telefone válido."), 400
    if not LOGIN_RE.match(login_name):
        return jsonify(error="O login deve ter de 3 a 40 letras, números, ponto, hífen ou sublinhado."), 400
    if login_name.lower() == os.environ.get("ADMIN_USER", "admin").lower():
        return jsonify(error="Esse login não está disponível."), 409
    if len(password) < 8 or len(password) > 200:
        return jsonify(error="A senha precisa ter pelo menos 8 caracteres."), 400
    try:
        with db() as conn:
            clash = conn.execute(
                "SELECT login, email FROM users WHERE LOWER(login) = LOWER(%s) OR LOWER(email) = LOWER(%s)",
                (login_name, email),
            ).fetchone()
            if clash:
                if clash["login"].lower() == login_name.lower():
                    return jsonify(error="Esse login já está em uso. Escolha outro."), 409
                return jsonify(error="Esse e-mail já tem cadastro. Use “Entrar”."), 409
            conn.execute(
                """INSERT INTO users (name, age, address, email, phone, login, password_hash)
                   VALUES (%s, %s, %s, %s, %s, %s, %s)""",
                (name, age, address, email, phone, login_name, generate_password_hash(password)),
            )
    except psycopg.errors.UniqueViolation:
        return jsonify(error="Login ou e-mail já cadastrado."), 409
    except Exception:
        app.logger.exception("Falha ao cadastrar usuário")
        return jsonify(error="Não foi possível criar a conta agora. Tente novamente."), 500
    session.clear()
    session["role"] = "user"
    session["name"] = name
    return jsonify(ok=True, role="user", name=name)


@app.post("/api/login")
def login():
    body = request.get_json(silent=True) or {}
    role = "admin" if body.get("role") == "admin" else "user"
    supplied_user = str(body.get("username", "")).strip()
    supplied_password = str(body.get("password", ""))

    if role == "admin":
        username = os.environ.get("ADMIN_USER", "admin")
        # Credencial inicial provisória; ADMIN_PASSWORD no Render pode substituí-la.
        # Troque a senha provisória após o primeiro acesso.
        password = os.environ.get("ADMIN_PASSWORD", "provisoria1")
        if not secrets.compare_digest(supplied_user, username) or not secrets.compare_digest(supplied_password, password):
            return jsonify(error="Usuário ou senha incorretos."), 401
        session.clear()
        session["is_admin"] = True
        session["role"] = "admin"
        session["name"] = "Administrador"
        return jsonify(ok=True, role="admin", name="Administrador")

    try:
        with db() as conn:
            row = conn.execute(
                "SELECT name, password_hash FROM users WHERE LOWER(login) = LOWER(%s) OR LOWER(email) = LOWER(%s)",
                (supplied_user, supplied_user),
            ).fetchone()
    except Exception:
        app.logger.exception("Falha ao consultar usuário")
        return jsonify(error="Não foi possível entrar agora. Tente novamente."), 500
    if not row or not check_password_hash(row["password_hash"], supplied_password):
        return jsonify(error="Login ou senha incorretos."), 401
    session.clear()
    session["role"] = "user"
    session["name"] = row["name"]
    return jsonify(ok=True, role="user", name=row["name"])


@app.get("/api/me")
def me():
    role = session.get("role")
    if role not in ("admin", "user"):
        return jsonify(authenticated=False)
    return jsonify(authenticated=True, role=role, name=session.get("name", ""))


@app.post("/api/logout")
def logout():
    session.clear()
    return jsonify(ok=True)


@app.get("/api/datasets")
@login_required
def list_datasets():
    try:
        with db() as conn:
            rows = conn.execute("SELECT payload FROM datasets ORDER BY name").fetchall()
        return jsonify(datasets=[row["payload"] for row in rows])
    except Exception:
        app.logger.exception("Não foi possível carregar as bases de dados")
        return jsonify(error="Não foi possível ler as bases de dados do PostgreSQL."), 500


@app.put("/api/datasets/<path:name>")
@admin_required
def put_dataset(name):
    payload = request.get_json(silent=True)
    if not isinstance(payload, dict):
        return jsonify(error="Formato de base de dados inválido."), 400
    if not name or len(name) > 500:
        return jsonify(error="Nome da base inválido."), 400
    payload["name"] = name
    try:
        with db() as conn:
            conn.execute("""
                INSERT INTO datasets (name, payload) VALUES (%s, %s)
                ON CONFLICT (name) DO UPDATE
                SET payload = EXCLUDED.payload, updated_at = NOW()
            """, (name, Jsonb(payload)))
        return jsonify(ok=True, name=name)
    except Exception:
        app.logger.exception("Falha ao salvar base de dados")
        return jsonify(error="Não foi possível salvar a base no PostgreSQL."), 500


@app.delete("/api/datasets/<path:name>")
@admin_required
def delete_dataset(name):
    try:
        with db() as conn:
            conn.execute("DELETE FROM datasets WHERE name = %s", (name,))
        return jsonify(ok=True)
    except Exception:
        app.logger.exception("Falha ao excluir base de dados")
        return jsonify(error="Não foi possível excluir a base no PostgreSQL."), 500


@app.get("/api/cms")
def get_cms():
    try:
        with db() as conn:
            rows = conn.execute("SELECT element_id, value FROM cms_content").fetchall()
        return jsonify(content={row["element_id"]: row["value"] for row in rows})
    except Exception:
        app.logger.exception("Falha ao carregar conteúdo editorial")
        return jsonify(error="Falha ao carregar conteúdo do PostgreSQL."), 500


@app.put("/api/cms/<element_id>")
@admin_required
def put_cms(element_id):
    if not element_id or len(element_id) > 200:
        return jsonify(error="Identificador de conteúdo inválido."), 400
    body = request.get_json(silent=True) or {}
    value = body.get("value")
    if not isinstance(value, str) or len(value) > 100_000:
        return jsonify(error="Conteúdo inválido ou acima do limite permitido."), 400
    try:
        with db() as conn:
            conn.execute("""
                INSERT INTO cms_content (element_id, value) VALUES (%s, %s)
                ON CONFLICT (element_id) DO UPDATE
                SET value = EXCLUDED.value, updated_at = NOW()
            """, (element_id, value))
        return jsonify(ok=True)
    except Exception:
        app.logger.exception("Falha ao salvar conteúdo editorial")
        return jsonify(error="Não foi possível salvar a edição no PostgreSQL."), 500


@app.errorhandler(413)
def too_large(_error):
    return jsonify(error="O arquivo enviado excede o limite de 25 MB."), 413


# Cria as tabelas automaticamente quando o PostgreSQL já estiver conectado.
# O endpoint /health também tenta inicializá-las novamente caso o banco demore a ficar disponível.
try:
    init_db()
except Exception:
    app.logger.warning("PostgreSQL ainda indisponível na inicialização; será verificado novamente em /health.")

# Inicia o monitoramento após a tentativa inicial de preparar o banco.
# Também funciona sob Gunicorn, pois é iniciado quando o módulo da aplicação é carregado.
start_keep_alive()


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "10000")), debug=False)
