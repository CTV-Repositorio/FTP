"""
Envío FTP -> FTP con extensión .mxf y correo de confirmación.

- Dos paneles: ORIGEN (izquierda) y DESTINO (derecha). En ambos se navega por carpetas
  (doble clic para entrar, ".." o la flecha ↑ para subir, o escribir la ruta y pulsar Enter).
- En el origen se seleccionan los archivos a enviar. La carpeta que esté abierta en el
  destino es donde se enviarán (se puede crear una carpeta nueva).
- Cada archivo se transfiere en streaming (sin guardarlo en disco) como "nombre.mxf.part"
  y, al terminar y verificar el tamaño, se renombra a "nombre.mxf".
- Si se corta la conexión, reintenta y REANUDA donde se quedó.
- Al final envía un correo con el resumen.

Configuración: config.json (se crea la primera vez junto al programa).
"""
import ftplib
import getpass
import json
import os
import posixpath
import queue
import smtplib
import socket
import ssl
import sys
import threading
import time
import tkinter as tk
from datetime import datetime
from email.message import EmailMessage
from tkinter import messagebox, simpledialog, ttk

BLOCK = 1024 * 1024  # 1 MB

APP_DIR = os.path.dirname(sys.executable if getattr(sys, "frozen", False) else os.path.abspath(__file__))
CONFIG_PATH = os.path.join(APP_DIR, "config.json")
LOG_PATH = os.path.join(APP_DIR, "envio_ftp.log")
RUTAS_PATH = os.path.join(APP_DIR, "ultimas_rutas.json")

DEFAULT_CONFIG = {
    "origen": {"host": "ftp.origen.com", "port": 21, "user": "usuario", "password": "clave",
               "ruta": "/", "tls": False},
    "destino": {"host": "ftp.destino.com", "port": 21, "user": "usuario", "password": "clave",
                "ruta": "/", "tls": False},
    "extension": ".mxf",
    "reintentos": 5,
    "smtp": {"host": "smtp.gmail.com", "port": 587, "modo": "starttls",
             "user": "tu@correo.com", "password": "clave_de_aplicacion",
             "from": "tu@correo.com", "to": ["destinatario@correo.com"]},
}


# ----------------------------------------------------------------------------- utilidades
def fmt_size(n):
    n = float(n)
    for u in ("B", "KB", "MB", "GB"):
        if n < 1024:
            return f"{n:.1f} {u}"
        n /= 1024
    return f"{n:.2f} TB"


def fmt_dur(s):
    s = int(s)
    return f"{s // 3600:02d}:{(s % 3600) // 60:02d}:{s % 60:02d}"


def padre(ruta):
    return posixpath.dirname(ruta.rstrip("/")) or "/"


class YaExiste(Exception):
    pass


def conectar(cfg, ruta=None):
    ftp = ftplib.FTP_TLS() if cfg.get("tls") else ftplib.FTP()
    ftp.encoding = "utf-8"
    ftp.connect(cfg["host"], int(cfg.get("port", 21)), timeout=120)
    ftp.login(cfg["user"], cfg["password"])
    if cfg.get("tls"):
        ftp.prot_p()
    try:  # keepalive para que no se caiga la conexión de control en transferencias largas
        ftp.sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
        if hasattr(ftp.sock, "ioctl"):
            ftp.sock.ioctl(socket.SIO_KEEPALIVE_VALS, (1, 30000, 10000))
    except Exception:
        pass
    ftp.cwd(ruta or cfg.get("ruta") or "/")
    ftp.voidcmd("TYPE I")
    return ftp


def cerrar(ftp):
    if ftp is None:
        return
    try:
        ftp.quit()
    except Exception:
        try:
            ftp.close()
        except Exception:
            pass


def listar_dir(ftp):
    """Devuelve (carpetas, archivos) de la carpeta actual. archivos = [(nombre, tamaño)]."""
    dirs, files = [], []
    try:
        for nombre, hechos in ftp.mlsd(facts=["type", "size"]):
            t = hechos.get("type", "").lower()
            if t == "dir":
                dirs.append(nombre)
            elif t == "file":
                files.append((nombre, int(hechos.get("size", 0))))
    except ftplib.error_perm:  # servidor sin MLSD
        dirs, files = [], []
        base = ftp.pwd()
        for nombre in ftp.nlst():
            nombre = posixpath.basename(nombre.rstrip("/"))
            if nombre in ("", ".", ".."):
                continue
            try:
                tam = ftp.size(nombre)
                if tam is None:
                    raise ftplib.error_perm("sin tamaño")
                files.append((nombre, tam))
            except ftplib.error_perm:
                try:
                    ftp.cwd(nombre)
                    dirs.append(nombre)
                    ftp.cwd(base)
                except ftplib.error_perm:
                    pass
    return sorted(dirs, key=str.lower), sorted(files, key=lambda x: x[0].lower())


def existe(ftp, nombre):
    try:
        ftp.size(nombre)
        return True
    except ftplib.error_perm:
        return False


def enviar_correo(cfg, asunto, cuerpo):
    msg = EmailMessage()
    msg["From"] = cfg["from"]
    msg["To"] = ", ".join(cfg["to"])
    msg["Subject"] = asunto
    msg.set_content(cuerpo)
    ctx = ssl.create_default_context()
    if cfg.get("modo", "starttls") == "ssl":
        s = smtplib.SMTP_SSL(cfg["host"], int(cfg["port"]), context=ctx, timeout=60)
    else:
        s = smtplib.SMTP(cfg["host"], int(cfg["port"]), timeout=60)
        s.starttls(context=ctx)
    try:
        if cfg.get("user"):
            s.login(cfg["user"], cfg["password"])
        s.send_message(msg)
    finally:
        try:
            s.quit()
        except Exception:
            pass


class Pipe:
    """Tubería: el hilo de descarga escribe, la subida lee. Sin pasar por disco."""

    def __init__(self, cancel, maxchunks=16):
        self.q = queue.Queue(maxchunks)
        self.cancel = cancel
        self.abort = threading.Event()
        self.buf = b""

    def _put(self, item):
        while True:
            if self.cancel.is_set() or self.abort.is_set():
                raise InterruptedError("Transferencia interrumpida")
            try:
                self.q.put(item, timeout=1)
                return
            except queue.Full:
                pass

    def write(self, data):  # lo llama retrbinary
        self._put(data)

    def finish(self, error=None):
        try:
            self._put(error)  # None = fin correcto
        except InterruptedError:
            pass

    def read(self, n):  # lo llama storbinary
        if not self.buf:
            while True:
                if self.cancel.is_set():
                    raise InterruptedError("Transferencia cancelada")
                try:
                    item = self.q.get(timeout=1)
                    break
                except queue.Empty:
                    pass
            if item is None:
                return b""
            if isinstance(item, BaseException):
                raise item
            self.buf = item
        data, self.buf = self.buf[:n], self.buf[n:]
        return data


# ----------------------------------------------------------------------------- aplicación
class App(tk.Tk):
    def __init__(self, cfg):
        super().__init__()
        self.cfg = cfg
        self.title("Envío FTP → .mxf")
        self.geometry("1150x760")
        self.minsize(900, 600)

        self.cancel = threading.Event()
        self.trabajando = False
        self.cargando = 0
        self.uiq = queue.Queue()
        self.sizes = {}
        self.prog = {"name": "", "size": 0, "done": 0}
        self.total = 0
        self.hecho_previo = 0
        self.idx = (0, 0)
        self.last_t = time.time()
        self.last_done = 0
        self.vel = 0.0
        self.src_dir = self.dst_dir = "/"

        guardadas = {}
        try:
            with open(RUTAS_PATH, encoding="utf-8") as f:
                guardadas = json.load(f)
        except Exception:
            pass
        self.ruta = {"origen": guardadas.get("origen") or cfg["origen"].get("ruta") or "/",
                     "destino": guardadas.get("destino") or cfg["destino"].get("ruta") or "/"}

        self.trees, self.vars = {}, {}
        self.nav_btns, self.nav_entries = [], []
        self._construir()
        self.protocol("WM_DELETE_WINDOW", self.al_cerrar)
        self.after(300, self.tick)

        for lado in ("origen", "destino"):
            self.navegar(lado, self.ruta[lado], alt=self.cfg[lado].get("ruta") or "/")

    # ---- interfaz
    def _panel(self, parent, lado, titulo):
        f = ttk.LabelFrame(parent, text=titulo, padding=6)
        barra = ttk.Frame(f)
        barra.pack(fill="x")
        b_up = ttk.Button(barra, text="↑", width=3, command=lambda: self.subir(lado))
        b_up.pack(side="left")
        var = tk.StringVar(value=self.ruta[lado])
        ent = ttk.Entry(barra, textvariable=var)
        ent.pack(side="left", fill="x", expand=True, padx=4)
        ent.bind("<Return>", lambda e: self.navegar(lado, var.get()))
        b_rf = ttk.Button(barra, text="⟳", width=3, command=lambda: self.navegar(lado, self.ruta[lado]))
        b_rf.pack(side="left")
        self.nav_btns += [b_up, b_rf]
        self.nav_entries.append(ent)
        self.vars[lado] = var

        cuerpo = ttk.Frame(f)
        cuerpo.pack(fill="both", expand=True, pady=(6, 0))
        tree = ttk.Treeview(cuerpo, columns=("nombre", "tam", "estado"), show="headings",
                            selectmode="extended" if lado == "origen" else "browse")
        tree.heading("nombre", text="Nombre")
        tree.heading("tam", text="Tamaño")
        tree.heading("estado", text="Estado")
        tree.column("nombre", width=330)
        tree.column("tam", width=90, anchor="e")
        if lado == "origen":
            tree.column("estado", width=110)
        else:
            tree.configure(displaycolumns=("nombre", "tam"))
            tree.tag_configure("gris", foreground="#808080")
        sb = ttk.Scrollbar(cuerpo, orient="vertical", command=tree.yview)
        tree.configure(yscrollcommand=sb.set)
        tree.pack(side="left", fill="both", expand=True)
        sb.pack(side="right", fill="y")
        tree.bind("<Double-1>", lambda e: self.doble_click(lado, e))
        self.trees[lado] = tree
        return f

    def _construir(self):
        top = ttk.Frame(self, padding=8)
        top.pack(fill="x")
        self.btn_todo = ttk.Button(top, text="Seleccionar todos los archivos", command=self.sel_todo)
        self.btn_todo.pack(side="left")
        self.btn_mkd = ttk.Button(top, text="📁+ Nueva carpeta en destino", command=self.nueva_carpeta)
        self.btn_mkd.pack(side="left", padx=6)
        self.btn_cancel = ttk.Button(top, text="■ Cancelar", command=self.cancelar, state="disabled")
        self.btn_cancel.pack(side="right")
        self.btn_enviar = ttk.Button(top, text="▶ Enviar seleccionados", command=self.enviar_click)
        self.btn_enviar.pack(side="right", padx=6)

        paneles = ttk.PanedWindow(self, orient="horizontal")
        paneles.pack(fill="both", expand=True, padx=8)
        paneles.add(self._panel(paneles, "origen", f"ORIGEN — {self.cfg['origen']['host']}  "
                                                    "(elige los archivos)"), weight=1)
        paneles.add(self._panel(paneles, "destino", f"DESTINO — {self.cfg['destino']['host']}  "
                                                     "(se envía a la carpeta abierta)"), weight=1)
        self.nav_btns += [self.btn_todo, self.btn_mkd, self.btn_enviar]

        pf = ttk.Frame(self, padding=(8, 8, 8, 0))
        pf.pack(fill="x")
        self.lbl_file = ttk.Label(pf, text="Archivo: —")
        self.lbl_file.pack(anchor="w")
        self.pb_file = ttk.Progressbar(pf, maximum=100)
        self.pb_file.pack(fill="x", pady=(0, 6))
        self.lbl_total = ttk.Label(pf, text="Total: —")
        self.lbl_total.pack(anchor="w")
        self.pb_total = ttk.Progressbar(pf, maximum=100)
        self.pb_total.pack(fill="x", pady=(0, 6))

        lf = ttk.Frame(self, padding=8)
        lf.pack(fill="x")
        self.txt = tk.Text(lf, height=8, state="disabled", wrap="word")
        self.txt.pack(fill="both", expand=True)

    def log(self, texto):
        linea = f"[{datetime.now():%H:%M:%S}] {texto}"
        self.uiq.put(("log", linea))
        try:
            with open(LOG_PATH, "a", encoding="utf-8") as f:
                f.write(f"{datetime.now():%Y-%m-%d} {linea}\n")
        except Exception:
            pass

    def _log_ui(self, linea):
        self.txt.configure(state="normal")
        self.txt.insert("end", linea + "\n")
        self.txt.see("end")
        self.txt.configure(state="disabled")

    def _refrescar_botones(self):
        libre = not self.trabajando and self.cargando == 0
        e = "normal" if libre else "disabled"
        for b in self.nav_btns:
            b.configure(state=e)
        for en in self.nav_entries:
            en.configure(state=e)
        self.btn_cancel.configure(state="normal" if self.trabajando else "disabled")

    # ---- navegación
    def navegar(self, lado, ruta, mkd=None, alt=None):
        if self.trabajando:
            return
        ruta = (ruta or "/").strip() or "/"
        self.cargando += 1
        self._refrescar_botones()
        threading.Thread(target=self._nav_worker, args=(lado, ruta, mkd, alt), daemon=True).start()

    def _nav_worker(self, lado, ruta, mkd, alt):
        ftp = None
        try:
            try:
                ftp = conectar(self.cfg[lado], ruta)
            except Exception:
                if not alt or alt == ruta:
                    raise
                ftp = conectar(self.cfg[lado], alt)
            if mkd:
                ftp.mkd(mkd)
                ftp.cwd(mkd)
            real = ftp.pwd()
            dirs, files = listar_dir(ftp)
            self.uiq.put(("dir", lado, real, dirs, files))
        except Exception as e:
            self.log(f"ERROR al abrir '{ruta}' en {lado}: {e}")
            self.uiq.put(("direrror", lado))
        finally:
            cerrar(ftp)

    def subir(self, lado):
        self.navegar(lado, padre(self.ruta[lado]))

    def doble_click(self, lado, ev):
        if self.trabajando or self.cargando:
            return
        iid = self.trees[lado].identify_row(ev.y)
        if iid == "up":
            self.subir(lado)
        elif iid.startswith("d:"):
            self.navegar(lado, posixpath.join(self.ruta[lado], iid[2:]))

    def nueva_carpeta(self):
        nombre = simpledialog.askstring("Nueva carpeta", f"Nombre de la carpeta nueva en:\n"
                                                         f"{self.ruta['destino']}", parent=self)
        if not nombre:
            return
        nombre = nombre.strip()
        if not nombre or "/" in nombre or "\\" in nombre:
            messagebox.showwarning("Nueva carpeta", "Nombre no válido.")
            return
        self.navegar("destino", self.ruta["destino"], mkd=nombre)

    def _llenar(self, lado, ruta, dirs, files):
        tree = self.trees[lado]
        tree.delete(*tree.get_children())
        self.ruta[lado] = ruta
        self.vars[lado].set(ruta)
        if ruta != "/":
            tree.insert("", "end", iid="up", values=("📁  ..  (subir)", "", ""))
        for d in dirs:
            tree.insert("", "end", iid="d:" + d, values=("📁  " + d, "", ""))
        for n, s in files:
            tree.insert("", "end", iid="f:" + n, values=("      " + n, fmt_size(s), ""),
                        tags=("gris",) if lado == "destino" else ())
        if lado == "origen":
            self.sizes = {n: s for n, s in files}
        self._log_ui(f"[{datetime.now():%H:%M:%S}] {lado.capitalize()}: {ruta} "
                     f"({len(dirs)} carpeta(s), {len(files)} archivo(s))")
        try:
            with open(RUTAS_PATH, "w", encoding="utf-8") as f:
                json.dump(self.ruta, f)
        except Exception:
            pass

    def sel_todo(self):
        t = self.trees["origen"]
        t.selection_set([i for i in t.get_children() if i.startswith("f:")])

    # ---- bucle de refresco de la interfaz
    def tick(self):
        try:
            while True:
                m = self.uiq.get_nowait()
                if m[0] == "log":
                    self._log_ui(m[1])
                elif m[0] == "dir":
                    self.cargando = max(0, self.cargando - 1)
                    self._llenar(m[1], m[2], m[3], m[4])
                    self._refrescar_botones()
                elif m[0] == "direrror":
                    self.cargando = max(0, self.cargando - 1)
                    self.vars[m[1]].set(self.ruta[m[1]])
                    self._refrescar_botones()
                elif m[0] == "estado":
                    t = self.trees["origen"]
                    if t.exists("f:" + m[1]):
                        t.set("f:" + m[1], "estado", m[2])
                elif m[0] == "fin":
                    self.trabajando = False
                    self._refrescar_botones()
                    self.pb_file["value"] = 0
                    messagebox.showinfo("Envío terminado", m[1])
                    self.navegar("destino", self.ruta["destino"])  # ver lo recién enviado
        except queue.Empty:
            pass

        if self.trabajando:
            p = self.prog
            n_act, n_tot = self.idx
            self.pb_file["value"] = 100 * p["done"] / (p["size"] or 1)
            total_done = self.hecho_previo + p["done"]
            self.pb_total["value"] = 100 * total_done / (self.total or 1)
            ahora = time.time()
            if ahora - self.last_t >= 1:
                self.vel = max(0.0, (total_done - self.last_done) / (ahora - self.last_t))
                self.last_t, self.last_done = ahora, total_done
            eta = (self.total - total_done) / self.vel if self.vel > 0 else 0
            self.lbl_file.configure(text=f"Archivo {n_act}/{n_tot}: {p['name']}  "
                                         f"({fmt_size(p['done'])} / {fmt_size(p['size'])})")
            self.lbl_total.configure(text=f"Total: {fmt_size(total_done)} / {fmt_size(self.total)}   "
                                          f"{fmt_size(self.vel)}/s   "
                                          f"Restante: {fmt_dur(eta) if eta else '—'}")
        self.after(300, self.tick)

    # ---- envío
    def enviar_click(self):
        sel = [i[2:] for i in self.trees["origen"].selection() if i.startswith("f:")]
        if not sel:
            messagebox.showinfo("Envío FTP", "Selecciona al menos un archivo en el panel de ORIGEN.\n"
                                             "(Las carpetas no se envían: entra en ellas con doble clic.)")
            return
        items = [(n, self.sizes[n]) for n in sel]
        total = sum(s for _, s in items)
        ext = self.cfg.get("extension", ".mxf")
        src_dir, dst_dir = self.ruta["origen"], self.ruta["destino"]
        if not messagebox.askyesno(
                "Confirmar envío",
                f"{len(items)} archivo(s), {fmt_size(total)}\n\n"
                f"DESDE:  {self.cfg['origen']['host']}  {src_dir}\n"
                f"HACIA:  {self.cfg['destino']['host']}  {dst_dir}\n\n"
                f"Se añadirá la extensión {ext}.\n\n¿Continuar?"):
            return
        self.cancel.clear()
        self.trabajando = True
        self.total, self.hecho_previo = total, 0
        self.last_t, self.last_done, self.vel = time.time(), 0, 0.0
        self._refrescar_botones()
        threading.Thread(target=self._worker, args=(items, src_dir, dst_dir), daemon=True).start()

    def cancelar(self):
        if messagebox.askyesno("Cancelar", "¿Cancelar el envío en curso?\n"
                                           "El archivo parcial quedará como .part en el destino "
                                           "y se reanudará la próxima vez."):
            self.cancel.set()
            self.log("Cancelando…")

    def al_cerrar(self):
        if self.trabajando:
            if not messagebox.askyesno("Salir", "Hay un envío en curso. ¿Cancelarlo y salir?"):
                return
            self.cancel.set()
            time.sleep(1.5)
        self.destroy()

    def avance(self, bloque):
        self.prog["done"] += len(bloque)

    def _worker(self, items, src_dir, dst_dir):
        self.src_dir, self.dst_dir = src_dir, dst_dir
        inicio = datetime.now()
        resultados = []
        n = len(items)
        for k, (nombre, tam) in enumerate(items, 1):
            self.idx = (k, n)
            if self.cancel.is_set():
                resultados.append((nombre, tam, "CANCELADO", ""))
                self.uiq.put(("estado", nombre, "Cancelado"))
                continue
            self.uiq.put(("estado", nombre, "Enviando…"))
            self.log(f"Enviando {nombre} ({fmt_size(tam)})")
            t0 = time.time()
            try:
                self.transferir(nombre, tam)
                dur = fmt_dur(time.time() - t0)
                resultados.append((nombre, tam, "OK", dur))
                self.uiq.put(("estado", nombre, "✔ Enviado"))
                self.log(f"OK {nombre} en {dur}")
            except InterruptedError:
                resultados.append((nombre, tam, "CANCELADO", ""))
                self.uiq.put(("estado", nombre, "Cancelado"))
                self.log(f"Cancelado {nombre}")
            except Exception as e:
                resultados.append((nombre, tam, "ERROR", str(e)))
                self.uiq.put(("estado", nombre, "✖ Error"))
                self.log(f"ERROR {nombre}: {e}")
            self.hecho_previo += tam
            self.prog = {"name": "", "size": 0, "done": 0}

        fin = datetime.now()
        ok = [r for r in resultados if r[2] == "OK"]
        err = [r for r in resultados if r[2] == "ERROR"]
        canc = [r for r in resultados if r[2] == "CANCELADO"]
        ext = self.cfg.get("extension", ".mxf")

        lineas = [f"Operador: {getpass.getuser()}  (equipo: {socket.gethostname()})",
                  f"Inicio: {inicio:%d/%m/%Y %H:%M:%S}",
                  f"Fin:    {fin:%d/%m/%Y %H:%M:%S}",
                  f"Origen:  {self.cfg['origen']['host']}  {src_dir}",
                  f"Destino: {self.cfg['destino']['host']}  {dst_dir}", ""]
        lineas.append(f"Enviados correctamente ({len(ok)}):")
        lineas += [f"  - {r[0]}{ext}  ({fmt_size(r[1])}, {r[3]})" for r in ok] or ["  (ninguno)"]
        if err:
            lineas += ["", f"Con error ({len(err)}):"] + [f"  - {r[0]}: {r[3]}" for r in err]
        if canc:
            lineas += ["", f"Cancelados ({len(canc)}):"] + [f"  - {r[0]}" for r in canc]
        cuerpo = "\n".join(lineas)

        asunto = f"[Envío FTP] {len(ok)} correctos, {len(err)} con error, {len(canc)} cancelados - {fin:%d/%m/%Y}"
        try:
            enviar_correo(self.cfg["smtp"], asunto, cuerpo)
            self.log("Correo de confirmación enviado.")
            extra = "\n\nCorreo de confirmación enviado."
        except Exception as e:
            self.log(f"ERROR al enviar el correo: {e}")
            extra = f"\n\n⚠ No se pudo enviar el correo: {e}"

        self.uiq.put(("fin", f"Correctos: {len(ok)}\nCon error: {len(err)}\nCancelados: {len(canc)}{extra}"))

    def transferir(self, nombre, size):
        cfg = self.cfg
        final = nombre + cfg.get("extension", ".mxf")
        tmp = final + ".part"
        intentos = int(cfg.get("reintentos", 5))
        ultimo = None

        for intento in range(1, intentos + 1):
            src = dst = None
            try:
                src = conectar(cfg["origen"], self.src_dir)
                dst = conectar(cfg["destino"], self.dst_dir)

                if existe(dst, final):
                    raise YaExiste(f"{final} ya existe en el destino (no se sobrescribe)")

                # ¿hay una parte ya subida? -> reanudar
                try:
                    offset = dst.size(tmp) or 0
                except ftplib.error_perm:
                    offset = 0
                if offset > size:
                    dst.delete(tmp)
                    offset = 0
                self.prog = {"name": nombre, "size": size, "done": offset}
                if offset:
                    self.log(f"  Reanudando desde {fmt_size(offset)}")

                if offset < size:
                    pipe = Pipe(self.cancel)

                    def bajar(src=src, pipe=pipe, offset=offset):
                        try:
                            src.retrbinary("RETR " + nombre, pipe.write, blocksize=BLOCK,
                                           rest=offset or None)
                            pipe.finish()
                        except BaseException as e:
                            pipe.finish(e)

                    th = threading.Thread(target=bajar, daemon=True)
                    th.start()
                    try:
                        dst.storbinary("STOR " + tmp, pipe, blocksize=BLOCK,
                                       callback=self.avance, rest=offset or None)
                    finally:
                        pipe.abort.set()
                        th.join(timeout=30)

                # verificar y renombrar
                n = dst.size(tmp)
                if n != size:
                    raise RuntimeError(f"Tamaño en destino ({n}) distinto del origen ({size})")
                dst.rename(tmp, final)
                return
            except YaExiste:
                raise
            except Exception as e:
                if self.cancel.is_set():
                    raise InterruptedError("Cancelado")
                ultimo = e
                self.log(f"  Intento {intento}/{intentos} fallido: {e}")
                if intento < intentos:
                    for _ in range(10):  # espera 10 s, atento a cancelar
                        if self.cancel.is_set():
                            raise InterruptedError("Cancelado")
                        time.sleep(1)
            finally:
                cerrar(src)
                cerrar(dst)
        raise RuntimeError(f"Falló tras {intentos} intentos: {ultimo}")


def main():
    if not os.path.exists(CONFIG_PATH):
        with open(CONFIG_PATH, "w", encoding="utf-8") as f:
            json.dump(DEFAULT_CONFIG, f, indent=2, ensure_ascii=False)
        r = tk.Tk()
        r.withdraw()
        messagebox.showinfo("Primera ejecución",
                            f"Se ha creado el archivo de configuración:\n{CONFIG_PATH}\n\n"
                            "Edítalo con los datos de los FTP y del correo, y vuelve a abrir el programa.")
        r.destroy()
        try:
            os.startfile(CONFIG_PATH)
        except Exception:
            pass
        return
    try:
        with open(CONFIG_PATH, encoding="utf-8") as f:
            cfg = json.load(f)
    except Exception as e:
        r = tk.Tk()
        r.withdraw()
        messagebox.showerror("Error en config.json", str(e))
        return
    App(cfg).mainloop()


if __name__ == "__main__":
    main()
