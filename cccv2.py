
from fastapi import FastAPI, HTTPException
import oracledb
import pandas as pd
from fastapi.middleware.cors import CORSMiddleware
import sys
import json
import os
from datetime import datetime, timedelta
from contextlib import asynccontextmanager
import asyncio

dados_cache = None
task = None
pool = None

# Configuração de conexão
# REMOVIDO CREDENCIAIS HARDCODED
DB_USER = os.getenv("DB_USER")
DB_PASSWORD = os.getenv("DB_PASSWORD")
DB_DSN = os.getenv("DB_DSN")

# Se não estiver definido, usa valores padrão (apenas se fornecidos via env para evitar hardcoding)
# Para desenvolvimento local, o usuário deve exportar as variáveis.
# https://github.com/fhxgui1/api_inventario.git


if not all([DB_USER, DB_PASSWORD, DB_DSN]):
    # Fallback apenas para DSN se necessário, mas credenciais devem ser seguras
    # Neste caso, vamos assumir que o ambiente terá as vars.
    pass

DB_CONFIG = {
    "user": DB_USER,
    "password": DB_PASSWORD,
    "dsn": DB_DSN
}

# Metrics file
FILE_PATH = "metrics.json"

# Variáveis globais consultáveis
current_counting_speed = None
current_total_items_counted = None
countingSpeed = None
totalItemsCounted = None

def get_current_hour():
    return datetime.now().strftime("%H:00")

def load_data():
    if not os.path.exists(FILE_PATH):
        return {
            "countingSpeed": [],
            "totalItemsCounted": []
        }
    try:
        with open(FILE_PATH, "r", encoding="utf-8") as f:
            return json.load(f)
    except Exception:
         return {
            "countingSpeed": [],
            "totalItemsCounted": []
        }

def save_data(data):
    with open(FILE_PATH, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2, ensure_ascii=False)

def update_or_create(array, hour, key, value):
    for item in array:
        if item["time"] == hour:
            item[key] = value
            return value

    array.append({
        "time": hour,
        key: value
    })
    return value

def update_metrics(items_per_min, total_items):
    global current_counting_speed
    global current_total_items_counted

    hour = get_current_hour()
    data = load_data()

    current_counting_speed = update_or_create(
        data["countingSpeed"],
        hour,
        "itemsPerMin",
        items_per_min
    )
    
    current_total_items_counted = update_or_create(
        data["totalItemsCounted"],
        hour,
        "total",
        total_items
    )
    save_data(data)

def get_dataframe(idinventario: int, typo: int):
    # Otimizações:
    # 1. Uso de REPLACE e NVL no SQL para evitar processamento linha a linha em Python.
    # 2. Uso de bind variables (:variable) para segurança e performance.
    query = """
        WITH localContagem AS (
        SELECT
            i.dataliberacao AS datainicio,
            i.datafinalizacao,
            REPLACE(NVL(NVL(pd.descrimp, p.descr), ''), ' ', '') AS produto,
            iv.barra AS ean,
            CASE
                WHEN COUNT(iv.idinvdet) = 0 THEN 'SEM CONTAGEM'
                WHEN (
                    SUM(DECODE(NVL(iv.liberado, 'N') || NVL(iv.ignorada, 'N'), 'SN', 1, 0)) +
                    SUM(DECODE(NVL(iv.liberado, 'N') || NVL(iv.ignorada, 'N'), 'NS', 1, 0)) +
                    SUM(DECODE(NVL(iv.liberado, 'N') || NVL(iv.ignorada, 'N'), 'SS', 1, 0))
                ) = COUNT(iv.idinvdet)
                AND SUM(DECODE(NVL(iv.liberado, 'N') || NVL(iv.ignorada, 'N'), 'SN', 1, 0)) > 0 THEN 'LIBERADA'
                WHEN SUM(DECODE(NVL(iv.liberado, 'N') || NVL(iv.ignorada, 'N'), 'NS', 1, 0) +
                         DECODE(NVL(iv.liberado, 'N') || NVL(iv.ignorada, 'N'), 'SS', 1, 0)) = COUNT(iv.idinvdet) THEN 'IGNORADA'
                ELSE 'NÃO LIBERADA - ' || COUNT(DISTINCT iv.idseq) || ' CONTAGEM'
            END AS SITUACAO,
            DECODE(iv.localvazio, 'S', 'SIM', 'NÃO') AS localvazio,
            SUM(DECODE(iv.idseq, 1, iv.qtd * iv.fator)) AS contagem1,
            MAX(DECODE(iv.idseq, 1, iv.datacont)) AS datacontagem1,
            SUM(DECODE(iv.idseq, 2, iv.qtd * iv.fator)) AS contagem2,
            MAX(DECODE(iv.idseq, 2, iv.datacont)) AS datacontagem2,
            SUM(DECODE(iv.idseq, 3, iv.qtd * iv.fator)) AS CONTAGEM3,
            MAX(DECODE(iv.idseq, 3, iv.datacont)) AS DATACONTAGEM3,
            SUM(DECODE(iv.idseq, 4, iv.qtd * iv.fator)) AS CONTAGEM4,
            MAX(DECODE(iv.idseq, 4, iv.datacont)) AS dataCONTAGEM4,
            SUM(DECODE(iv.idseq, 5, iv.qtd * iv.fator)) AS CONTAGEM5,
            MAX(DECODE(iv.idseq, 5, iv.datacont)) AS dataCONTAGEM5,
            REPLACE(NVL(iv.IDLOCAL, ''), ' ', '') AS IDLOCAL,
            iv.idproduto,
            MAX(NVL(ie.SALDOANTERIOR, 0)) AS SALDOANTERIOR
        FROM inventario i
        JOIN invdet iv ON iv.idinventario = i.idinventario
        JOIN local lo ON lo.idarmazem = iv.idarmazem AND lo.IDLOCAL = iv.IDLOCAL
        JOIN produto p ON p.idproduto = iv.idproduto
        LEFT JOIN produtodepositante pd ON pd.idproduto = p.idproduto
        LEFT JOIN (SELECT idinventario, IDLOCAL, SUM(estoque) AS SALDOANTERIOR
            FROM invest GROUP BY idinventario, IDLOCAL
        ) ie ON ie.idinventario = iv.idinventario AND ie.IDLOCAL = iv.IDLOCAL
        WHERE i.idinventario = :idinventario
        GROUP BY i.idinventario, TRUNC(i.datahora), i.dataliberacao, i.datafinalizacao, 
                 pd.codigointerno, p.codreferencia, NVL(pd.descrimp, p.descr), 
                 iv.barra, iv.loteindustria, iv.datavencimento, 
                 DECODE(iv.localvazio, 'S', 'SIM', 'NÃO'), iv.IDLOCAL, iv.identidade, iv.idproduto
                 
    ORDER BY 1,2,8,10,12 DESC
    )
    SELECT * FROM localContagem
    """
    
    try:
        # acquire() bloqueia, então ok em função sync, mas ruim em async def.
        with pool.acquire() as conn:
            with conn.cursor() as cursor:
                cursor.execute(query, [idinventario])
                # Fetchall direto é mais eficiente do que iterar em Python
                rows = cursor.fetchall()
                # Nomes das colunas do cursor
                columns = [col[0] for col in cursor.description]

        if typo == 1:
            # Lista de dicionários
            return [dict(zip(columns, row)) for row in rows]
        elif typo == 2:
            # DataFrame direto
            return pd.DataFrame(rows, columns=columns)

    except Exception as e:
        print(f"ERRO SQL: {e}", file=sys.stderr)
        raise HTTPException(status_code=500, detail=f"Erro ao executar query: {str(e)}")

def produtividade(hora_inicio, hora_fim, idinventario):
    query = """
    SELECT sum(qtd) as total, sum(qtd)/60 as quant_min
    FROM invdet
    WHERE idinventario = :idinventario
    AND datacont >= TO_DATE(:data_inicio, 'DD/MM/YYYY HH24:MI:SS')
    AND datacont <  TO_DATE(:data_fim, 'DD/MM/YYYY HH24:MI:SS')
    """
    
    # Usa a data atual em vez de hardcoded "17/09/2024"
    # Assumindo que o monitoramento é do dia atual.
    today_str = datetime.now().strftime("%d/%m/%Y")
    dt_inicio = f"{today_str} {hora_inicio}"
    dt_fim = f"{today_str} {hora_fim}"

    try:
       with pool.acquire() as conn:
            with conn.cursor() as cursor:
                cursor.execute(query, {
                    "idinventario": idinventario,
                    "data_inicio": dt_inicio,
                    "data_fim": dt_fim
                })
                row = cursor.fetchone()
                
            if row:
                total = row[0] if row[0] is not None else 0
                quant_min = row[1] if row[1] is not None else 0
                return [total, quant_min]
            return [0, 0]

    except Exception as e:
        print(f"ERRO SQL Produtividade: {e}", file=sys.stderr)
        return [0, 0]

def especific(busca: str, idinventario: int):
    queryespecific = """
    SELECT i.idseq, i.IDLOCAL, pd.codigointerno as sku, i.barra, i.qtd, i.fator, (i.qtd*i.fator) total, i.liberado, i.ignorada
    FROM invdet i
    LEFT JOIN produtodepositante pd ON pd.idproduto=i.idproduto
    WHERE idinventario = :idinventario
    AND IDLOCAL LIKE :busca
    """
    try:
       with pool.acquire() as conn:
            with conn.cursor() as cursor:
                # Passa a busca com wildcards como parâmetro
                cursor.execute(queryespecific, {"idinventario": idinventario, "busca": f"%{busca}%"})
                rows = cursor.fetchall()
                
                # Mapeamento manual para garantir chaves esperadas ou consistência
                keys = ['IDSEQ', 'IDLOCAL', 'PRODUTO', 'EAN', 'QTD', 'FATOR', 'TOTAL', 'LIBERADO', 'IGNORADA']
                return [dict(zip(keys, row)) for row in rows]
                
    except Exception as e:
        print(f"ERRO SQL Especific: {e}", file=sys.stderr)
        raise HTTPException(status_code=500, detail=f"Erro ao executar query: {str(e)}")

def horaAtualAnterior():
    agora = datetime.now()
    hora_atuall = agora.replace(minute=0, second=0, microsecond=0)
    hora_anteriorr = hora_atuall - timedelta(hours=1)
    # Retorna [Atual, Anterior]
    return [hora_atuall.strftime("%H:%M:%S"), hora_anteriorr.strftime("%H:%M:%S")]

async def atualizar_cache():
    global dados_cache
    global countingSpeed
    global totalItemsCounted

    while True:        
        try:
            # Executa operações bloqueantes em thread separada
            # 1. get_dataframe
            dados_cache = await asyncio.to_thread(get_dataframe, 7848, 1)

            times = horaAtualAnterior()
            # 2. produtividade
            dadosprod = await asyncio.to_thread(produtividade, times[1], times[0], 7848)
            
            # 3. update_metrics (File I/O)
            await asyncio.to_thread(update_metrics, items_per_min=dadosprod[1], total_items=dadosprod[0])

            metric = await asyncio.to_thread(load_data)
            print(f"Cache atualizado: {datetime.now()}")
            
            countingSpeed = metric["countingSpeed"]
            totalItemsCounted = metric["totalItemsCounted"]
            
        except Exception as e:
            print(f"Erro no loop de cache: {e}")

        await asyncio.sleep(120)

@asynccontextmanager
async def lifespan(app: FastAPI):
    global task
    global pool
    
    # Validação mínima de configuração
    if not DB_CONFIG["user"] or not DB_CONFIG["password"]:
        print("AVISO: Credenciais de banco de dados não configuradas (DB_USER/DB_PASSWORD).")
    
    # Inicializa Connection Pool
    try:
        pool = oracledb.create_pool(
            user=DB_CONFIG["user"],
            password=DB_CONFIG["password"],
            dsn=DB_CONFIG["dsn"],
            min=2,
            max=10,
            increment=1
        )
        print("Connection pool criado com sucesso.")
    except Exception as e:
        print(f"Falha ao criar connection pool: {e}")
    
    task = asyncio.create_task(atualizar_cache())
    yield
    task.cancel()
    if pool:
        pool.close()
        print("Connection pool fechado.")

app = FastAPI(lifespan=lifespan)

origins = [
    "http://localhost:3000",
    "http://127.0.0.1:3000",
    "http://localhost:5173", 
    "http://localhost"
]
app.add_middleware(
    CORSMiddleware,
    allow_origins=origins,   
    allow_credentials=False,  
    allow_methods=["*"],
    allow_headers=["*"]
)

# ENDPOINTS
# Alterado de 'async def' para 'def' para que o FastAPI execute em thread pool,
# evitando que chamadas de BD bloqueantes travem o loop de eventos.

@app.get("/enviar-dados")
def enviar_dados(idinventario: int = 7848):
    # Usa cache se disponível e ID for o padrão
    if idinventario == 7848 and dados_cache is not None:
        return dados_cache
    return get_dataframe(idinventario, 1)

@app.get("/especifico/{IDLOCAL}")
def enviar_dadoss(IDLOCAL: str, idinventario: int = 7848):
    return especific(IDLOCAL, idinventario)

@app.get("/dashboard")
def get_dashboard(idinventario: int = 7848):
    # Tenta usar o cache convertido para DataFrame para evitar nova query
    if idinventario == 7848 and dados_cache is not None:
        data = pd.DataFrame(dados_cache)
    else:
        data = get_dataframe(idinventario, 2)

    if data.empty:
         return {
            'total_enderecos': 0,
            'enderecos_liberados': 0,
            'totalnao': 0,
            'percent_liberados': 0,
            'percent_3_contagem': 0,
            'percent_2_contagem': 0,
            'percent_1_contagem': 0,
            'percent_divergencia_com_duas_contagens': 0,
            'totalItemsCounted': totalItemsCounted,
            'countingSpeed': countingSpeed
        }

    # Cálculos
    total_enderecos = int(data['IDLOCAL'].nunique())
    enderecos_liberados = int(data.loc[data['SITUACAO'] == 'LIBERADA', 'IDLOCAL'].nunique())
    percent_liberados = (enderecos_liberados / total_enderecos) * 100 if total_enderecos > 0 else 0
    
    total_linhas = len(data)
    
    # Contagens
    perc_3 = (data['CONTAGEM3'].count() / total_linhas * 100) if total_linhas > 0 else 0    
    perc_1 = (data['CONTAGEM1'].count() / total_linhas * 100) if total_linhas > 0 else 0
    perc_2 = (data['CONTAGEM2'].count() / total_linhas * 100) if total_linhas > 0 else 0
    
    percent_final = 0
    
    # Auditoria otimizada
    df_lib = data[data['SITUACAO'] == 'LIBERADA']
    if not df_lib.empty:
        col_contagens = ['CONTAGEM1','CONTAGEM2','CONTAGEM3','CONTAGEM4','CONTAGEM5']
        
        # Verifica duplicatas nas contagens (apenas valores não nulos)
        duas_contagens = df_lib[col_contagens].apply(lambda x: x.dropna().duplicated().any(), axis=1)
        
        # Verifica diferença de saldo
        # Pega a primeira contagem válida
        first_contagem = df_lib[col_contagens].bfill(axis=1).iloc[:, 0]
        # Compara com saldo
        dif_saldo = (first_contagem != df_lib['SALDOANTERIOR']) & first_contagem.notna()
        
        condicao_final = duas_contagens & dif_saldo
        percent_final = (condicao_final.sum() / total_enderecos) * 100

    totalnao = total_enderecos - enderecos_liberados
    
    return {
        'total_enderecos': total_enderecos,
        'enderecos_liberados': enderecos_liberados,
        'totalnao': totalnao,
        'percent_liberados': round(percent_liberados, 2),
        'percent_3_contagem': round(perc_3, 2),
        'percent_2_contagem': round(perc_2, 2),
        'percent_1_contagem': round(perc_1, 2),
        'percent_divergencia_com_duas_contagens': round(percent_final, 2),
        'totalItemsCounted': totalItemsCounted,
        'countingSpeed': countingSpeed
    }

if __name__ == "__main__":
    import uvicorn
    uvicorn.run("ccc:app", host="0.0.0.0", port=8000, reload=True)
