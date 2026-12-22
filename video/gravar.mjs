// Executa o teste completo com comandos reais e grava a tela (terminal + Grafana).
// Uso, com a stack no ar: node video/gravar.mjs   (Node 22+ e Google Chrome)
import { spawn } from "node:child_process";
import { mkdirSync, rmSync, writeFileSync, mkdtempSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

const pasta = dirname(fileURLToPath(import.meta.url));
const raiz = dirname(pasta);
const frames = join(pasta, "frames");
const CHROME = process.env.CHROME ?? "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome";
const PORTA = 9333;
const espera = (s) => new Promise((r) => setTimeout(r, s * 1000));

rmSync(frames, { recursive: true, force: true });
mkdirSync(frames);
const perfil = mkdtempSync(join(tmpdir(), "gravacao-"));
const chrome = spawn(CHROME, ["--headless=new", `--remote-debugging-port=${PORTA}`,
  `--user-data-dir=${perfil}`, "--window-size=1600,900", "--hide-scrollbars", "--no-first-run",
  pathToFileURL(join(pasta, "tela.html")).href], { stdio: "ignore" });

let alvo;
for (let i = 0; i < 40 && !alvo; i++) {
  await espera(0.25);
  try {
    const abas = await (await fetch(`http://127.0.0.1:${PORTA}/json`)).json();
    alvo = abas.find((a) => a.type === "page");
  } catch {}
}
if (!alvo) throw new Error("O Chrome não iniciou");

const ws = new WebSocket(alvo.webSocketDebuggerUrl);
await new Promise((r) => (ws.onopen = r));
let id = 0;
const quadros = [];
const cdp = (method, params = {}) => ws.send(JSON.stringify({ id: ++id, method, params }));
ws.onmessage = ({ data }) => {
  const m = JSON.parse(data);
  if (m.method !== "Page.screencastFrame") return;
  const nome = `${String(quadros.length).padStart(5, "0")}.jpg`;
  writeFileSync(join(frames, nome), Buffer.from(m.params.data, "base64"));
  quadros.push({ nome, t: m.params.metadata.timestamp });
  cdp("Page.screencastFrameAck", { sessionId: m.params.sessionId });
};
const js = (fn, ...args) =>
  cdp("Runtime.evaluate", { expression: `${fn}(${args.map((a) => JSON.stringify(a)).join(",")})` });
const legenda = (t) => { console.log(`\n### ${t}`); js("legenda", t); };
let ultimaLinha = "";
const linha = (texto, c) => {
  const t = texto.replace(/\x1b\[[0-9;]*[A-Za-z]/g, ""); // remove códigos de cor do terminal
  ultimaLinha = t;
  console.log(t); js("linha", t, c ?? "");
};

function executar(cmd, args, mostrar) {
  linha(`$ ${mostrar}`, "cmd");
  return new Promise((ok, falha) => {
    const p = spawn(cmd, args, { cwd: raiz, stdio: ["ignore", "pipe", "ignore"] });
    let resto = "";
    p.stdout.on("data", (d) => {
      const partes = (resto + d).split("\n");
      resto = partes.pop();
      partes.filter((l) => l.trim()).forEach((l) => linha(l));
    });
    p.on("close", (c) => (c === 0 ? ok() : falha(new Error(`${mostrar} saiu com ${c}`))));
  });
}
function acompanharConsumidor(desde) {
  const p = spawn("docker", ["compose", "logs", "-f", "--no-log-prefix", "--since", desde, "consumidor"],
    { cwd: raiz, stdio: ["ignore", "pipe", "ignore"] });
  let resto = "";
  p.stdout.on("data", (d) => {
    const partes = (resto + d).split("\n");
    resto = partes.pop();
    partes.filter((l) => l.trim()).forEach((l) => linha(`  ${l}`));
  });
  return p;
}
const consulta = async (q) => {
  const r = await (await fetch(`http://localhost:9090/api/v1/query?query=${encodeURIComponent(q)}`)).json();
  return Number(r.data.result[0]?.value[1] ?? 0);
};
async function ate(q, condicao, limite = 60) {
  for (let i = 0; i < limite; i++) {
    const v = await consulta(q);
    if (condicao(v)) return v;
    await espera(1);
  }
  throw new Error(`Tempo esgotado: ${q}`);
}
const produzir = (n, duracao) => executar("docker",
  ["compose", "run", "--rm", "-T", "produtor", "python", "produtor.py", String(n), "--duracao", String(duracao)],
  `docker compose run --rm produtor python produtor.py ${n} --duracao ${duracao}`);
const PENDENTES = 'sum(rabbitmq_detailed_queue_messages{queue="tarefas"})';
const ALERTA = 'count(ALERTS{alertname="MuitasTarefasPendentes",alertstate="firing"}) or vector(0)';

let logs;
try {
  cdp("Emulation.setDeviceMetricsOverride", { width: 1600, height: 900, deviceScaleFactor: 1, mobile: false });
  await espera(4); // carregamento do Grafana
  cdp("Page.startScreencast", { format: "jpeg", quality: 85, maxWidth: 1600, maxHeight: 900 });
  legenda("RabbitMQ + Prometheus + Grafana: fila vazia, consumidor ativo");
  await executar("docker", ["compose", "ps", "--format", "{{.Service}}: {{.Status}}"], "docker compose ps");
  await espera(3);

  legenda("1. Produtor envia 12 tarefas e o consumidor processa");
  logs = acompanharConsumidor(new Date().toISOString());
  await produzir(12, 1.5);
  // Interrompe perto do fim da 5ª tarefa, depois de o Prometheus coletar as 4 concluídas.
  while (!ultimaLinha.includes("[processando] Enviar e-mail #5")) await espera(0.05);
  await espera(1.1);

  legenda("2. Consumidor interrompido no meio de uma tarefa");
  await executar("docker", ["compose", "kill", "consumidor"], "docker compose kill consumidor");
  await espera(6);

  legenda("3. Mais 10 tarefas enviadas com o consumidor parado: elas ficam na fila");
  await produzir(10, 1);
  await ate(ALERTA, (v) => v === 1);
  linha(`ALERTA DISPARADO: ${await consulta(PENDENTES)} mensagens pendentes (limite: 10)`, "alerta");
  await espera(4);

  legenda("4. Consumidor reiniciado: retoma a fila, incluindo a tarefa interrompida");
  const retomada = new Date().toISOString();
  await executar("docker", ["compose", "start", "consumidor"], "docker compose start consumidor");
  logs = acompanharConsumidor(retomada);
  await ate("max(tarefas_processadas_total)", (v) => v === 22);
  await ate(PENDENTES, (v) => v === 0);
  await ate(ALERTA, (v) => v === 0);

  legenda("5. Resultado: tudo que foi enviado foi processado");
  await executar("docker", ["compose", "run", "--rm", "-T", "produtor", "python", "relatorio.py"],
    "docker compose run --rm produtor python relatorio.py");
  await espera(5);
  cdp("Page.stopScreencast");
  const fim = Date.now() / 1000;
  const lista = quadros.map((q, i) =>
    `file '${q.nome}'\nduration ${Math.max(0.001, (quadros[i + 1]?.t ?? fim) - q.t).toFixed(4)}`);
  lista.push(`file '${quadros.at(-1).nome}'`);
  writeFileSync(join(frames, "lista.txt"), lista.join("\n"));
  console.log(`\n${quadros.length} quadros, ${(fim - quadros[0].t).toFixed(1)} s`);
} finally {
  logs?.kill();
  const saiu = new Promise((r) => chrome.once("exit", r));
  chrome.kill();
  await saiu;
  rmSync(perfil, { recursive: true, force: true, maxRetries: 5, retryDelay: 200 });
}
