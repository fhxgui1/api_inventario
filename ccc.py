
from fastapi import FastAPI, HTTPException
import oracledb
import pandas as pd
from fastapi.middleware.cors import CORSMiddleware
import sys
import json
import os
from datetime import datetime
from contextlib import asynccontextmanager
import asyncio
from datetime import datetime, timedelta
import random


dados_cache = None
task = None
app = FastAPI()

# --- CONFIGURAÇÃO CORS BLINDADA --- 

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

# Configuração de conexão

DB_CONFIG = {
    "user": "TAGIACONSULTA",
    "password": "1A0CY9QWZh",
    "dsn": oracledb.makedsn('192.168.20.254', '1521', service_name='dbprod')
}

dsn = oracledb.makedsn('192.168.20.254', '1521', service_name='dbprod')
connection = oracledb.Connection(user='TAGIACONSULTA', password='1A0CY9QWZh', dsn=dsn)


def get_dataframe(idinventario: int,typo:int):

    query = f"""

        WITH localContagem AS (
        SELECT
            i.dataliberacao AS datainicio,
            i.datafinalizacao,
            NVL(pd.descrimp, p.descr) AS produto,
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
            iv.IDLOCAL,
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
        WHERE i.idinventario = {idinventario}
        GROUP BY i.idinventario, TRUNC(i.datahora), i.dataliberacao, i.datafinalizacao, 
                 pd.codigointerno, p.codreferencia, NVL(pd.descrimp, p.descr), 
                 iv.barra, iv.loteindustria, iv.datavencimento, 
                 DECODE(iv.localvazio, 'S', 'SIM', 'NÃO'), iv.IDLOCAL, iv.identidade, iv.idproduto
                 
    order by 1,2,8,10,12 desc
    )
    SELECT * FROM localContagem
    where situacao ='LIBERADA'

    """
    
    try:
        with oracledb.connect(
            user=DB_CONFIG["user"], 
            password=DB_CONFIG["password"], 
            dsn=DB_CONFIG["dsn"]
        ) as conn:
            
            with conn.cursor() as cursor:
                resultquery = cursor.execute(query).fetchall()
                data = []

                for x in resultquery:
                    linha = {
                        'DATAINICIO':      x[0],
                        'DATAFINALIZACAO': x[1],
                        'PRODUTO':         str(x[2] or "").replace(' ', ''),
                        'EAN':             x[3],
                        'SITUACAO':        x[4],
                        'LOCALVAZIO':      x[5],
                        'CONTAGEM1':       x[6],
                        'DATACONTAGEM1':   x[7],
                        'CONTAGEM2':       x[8],
                        'DATACONTAGEM2':   x[9],
                        'CONTAGEM3':       x[10],
                        'DATACONTAGEM3':   x[11],
                        'CONTAGEM4':       x[12],
                        'DATACONTAGEM4':   x[13],
                        'CONTAGEM5':       x[14],
                        'DATACONTAGEM5':   x[15],
                        'IDLOCAL':         str(x[16] or "").replace(' ', ''),
                        'IDPRODUTO':       x[17],
                        'SALDOANTERIOR':   x[18],
                    }
                    data.append(linha)
                if typo==1:
                    return data
                elif typo==2:
                    datac=pd.DataFrame(data)
                    
                    return datac
                        

    except Exception as e:
        print(f"ERRO SQL: {e}", file=sys.stderr)
        raise HTTPException(status_code=500, detail=f"Erro ao executar query: {str(e)}")


def produtividade(data_inicio, data_fim, idinventario):
    query = """
    SELECT NVL(SUM(qtd), 0) as total, 
           NVL(SUM(qtd), 0) / 60 as quant_min
    FROM invdet
    WHERE idinventario = :idinventario
    AND datacont >= :data_inicio
    AND datacont <  :data_fim
    """
    try:
        with oracledb.connect(
             user=DB_CONFIG["user"], 
             password=DB_CONFIG["password"], 
             dsn=DB_CONFIG["dsn"]
        ) as conn:
            
            with conn.cursor() as cursor:
                # Usando bind variables para segurança e performance
                result = cursor.execute(query, {
                    "idinventario": idinventario,
                    "data_inicio": data_inicio,
                    "data_fim": data_fim
                }).fetchone()
                
                if result:
                    return [result[0], result[1]]
                return [0, 0]

    except Exception as e:
        print(f"ERRO SQL (produtividade): {e}", file=sys.stderr)
        return [0, 0]



def get_intervalo_atual():
    """Retorna o datetime do início da hora atual e o início da próxima hora (ex: 10:00:00 e 11:00:00)."""
    agora = datetime.now()
    inicio_hora = agora.replace(minute=0, second=0, microsecond=0)
    fim_hora = inicio_hora + timedelta(hours=1)
    return inicio_hora, fim_hora


# Resolve o caminho absoluto baseado no local do script
FILE_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "metrics.json")

# ===== VARIÁVEIS GLOBAIS CONSULTÁVEIS =====
current_counting_speed = None
current_total_items_counted = None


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





def update_metrics(items_per_min, total_items):
    global current_counting_speed
    global current_total_items_counted

    hour = get_current_hour()
    data = load_data()

    # Atualiza countingSpeed
    item_speed = next((item for item in data["countingSpeed"] if item["time"] == hour), None)
    if item_speed:
        item_speed["itemsPerMin"] = items_per_min
    else:
        data["countingSpeed"].append({"time": hour, "itemsPerMin": items_per_min})

    # Atualiza totalItemsCounted
    item_total = next((item for item in data["totalItemsCounted"] if item["time"] == hour), None)
    if item_total:
        item_total["total"] = total_items
    else:
        data["totalItemsCounted"].append({"time": hour, "total": total_items})

    current_counting_speed = items_per_min
    current_total_items_counted = total_items
    
    save_data(data)

# ===== EXEMPLO DE USO =====

def gerar_dados_simulados():
    """Gera dados fictícios para inventário e produtividade."""
    inventario = []
    # Simular ~50 locais variados
    for i in range(50):
        situacao = random.choice(['LIBERADA', 'PENDENTE', 'EM CONTAGEM', 'DIVERGENTE'])
        local_id = f"LOC-{i+1:03d}"
        
        # Simular contagens progressivas
        c1 = random.randint(1, 100)
        c2 = c1 if random.random() > 0.7 else random.randint(1, 100)
        c3 = c2 if random.random() > 0.8 else random.randint(1, 100)
        
        item = {
            'DATAINICIO': datetime.now() - timedelta(minutes=random.randint(10, 120)),
            'DATAFINALIZACAO': datetime.now() if situacao == 'LIBERADA' else None,
            'PRODUTO': f'PRODUTO-{random.randint(1000, 9999)}',
            'EAN': f'789{random.randint(100000000, 999999999)}',
            'SITUACAO': situacao,
            'LOCALVAZIO': 'SIM' if random.random() < 0.1 else 'NÃO',
            'CONTAGEM1': c1,
            'DATACONTAGEM1': datetime.now() - timedelta(minutes=60),
            'CONTAGEM2': c2 if random.random() > 0.3 else None,
            'DATACONTAGEM2': datetime.now() - timedelta(minutes=30),
            'CONTAGEM3': c3 if random.random() > 0.6 else None,
            'DATACONTAGEM3': datetime.now(),
            'CONTAGEM4': None,
            'DATACONTAGEM4': None,
            'CONTAGEM5': None,
            'DATACONTAGEM5': None,
            'IDLOCAL': local_id,
            'IDPRODUTO': random.randint(1, 500),
            'SALDOANTERIOR': random.randint(0, 100)
        }
        inventario.append(item)

    # Simular produtividade [total, quant_min]
    total = random.randint(500, 5000)
    quant_min = random.uniform(10.0, 120.0)
    
    return inventario, [total, quant_min]


async def atualizar_cache():
    global dados_cache
    global countingSpeed
    global totalItemsCounted

    while True:
        try:
            # --- USANDO DADOS FICTÍCIOS ---
            rt=pd.DataFrame()
            rt, dados_prod = gerar_dados_simulados()
            dados_inv=get_dataframe(7848,1)

            
            # Atualiza cache global
            dados_cache = dados_inv
            
            # Atualiza métricas e salva no arquivo
            update_metrics(items_per_min=dados_prod[1], total_items=dados_prod[0])

            metric = load_data()
            print(f"Metrics Updated/Saved at {FILE_PATH}: {metric['countingSpeed'][-1] if metric['countingSpeed'] else 'Empty'}")
            
            if metric:
                countingSpeed = metric.get("countingSpeed", [])
                totalItemsCounted = metric.get("totalItemsCounted", [])
                
        except Exception as e:
            print(f"ERRO no loop atualizar_cache: {e}")

        await asyncio.sleep(120)

@asynccontextmanager
async def lifespan(app: FastAPI):
    global task
    task = asyncio.create_task(atualizar_cache())
    yield
    task.cancel()

app = FastAPI(lifespan=lifespan)

def especific(a:str,b:int):
    queryespecific=f"""
    select i.idseq,i.IDLOCAL,pd.codigointerno as sku,i.barra, i.qtd,i.fator,(i.qtd*i.fator) total, i.liberado,  i.ignorada
    from invdet i
    left join produtodepositante pd on pd.idproduto=i.idproduto
    where idinventario={b}
    and IDLOCAL like '%{a}%'
    """    
    try:
       
       with oracledb.connect(
            user=DB_CONFIG["user"], 
            password=DB_CONFIG["password"], 
            dsn=DB_CONFIG["dsn"]
        ) as conn:
            
            with conn.cursor() as cursor:
                resultquery = cursor.execute(queryespecific).fetchall()

                data = []
                for x in resultquery:
                    linha = {
                        'IDSEQ':        x[0],
                        'IDLOCAL':      x[1],
                        'PRODUTO':      x[2],
                        'EAN':          x[3],
                        'QTD':          x[4],
                        'FATOR':        x[5],
                        'TOTAL':        x[6],
                        'LIBERADO':     x[7],
                        'IGNORADA':     x[8]
                    }
                    data.append(linha)
            
            return data
    except Exception as e:
        print(f"ERRO SQL: {e}", file=sys.stderr)
        raise HTTPException(status_code=500, detail=f"Erro ao executar query: {str(e)}")


# --- ENDPOINTS ---

@app.get("/enviar-dados")
async def enviar_dados(idinventario: int = 7848):
    df = dados_cache
    return df

@app.get("/especifico/{IDLOCAL}")
async def enviar_dadoss(IDLOCAL: str, idinventario: int = 7848):
    df = especific(IDLOCAL, idinventario)
    return df


@app.get("/dashboard")
async def get_dashboard(idinventario: int = 7848):
    data = get_dataframe(idinventario,2)

    # Cálculos das métricas
    total_enderecos = int(data['IDLOCAL'].nunique())
    enderecos_liberados = int(data.loc[data['SITUACAO'] == 'LIBERADA', 'IDLOCAL'].nunique())
    percent_liberados = (enderecos_liberados / total_enderecos) * 100 if total_enderecos > 0 else 0
    
    total_linhas = len(data)
    perc_3 = (data['CONTAGEM3'].notna().sum() / total_linhas * 100) if total_linhas > 0 else 0    
    perc_1 = (data['CONTAGEM1'].notna().sum() / total_linhas * 100) if total_linhas > 0 else 0
    perc_2 = (data['CONTAGEM2'].notna().sum() / total_linhas * 100) if total_linhas > 0 else 0
    
    # Lógica de auditoria
    col_contagens = ['CONTAGEM1','CONTAGEM2','CONTAGEM3','CONTAGEM4','CONTAGEM5']
    df_lib = data[data['SITUACAO'] == 'LIBERADA'].copy()
    
    percent_final = 0
    if not df_lib.empty:
        df_lib['duas_contagens_iguais'] = df_lib[col_contagens].apply(lambda x: x.duplicated().any(), axis=1)
        
        def contagem_dif_saldo(linha):
            for c in col_contagens:
                if pd.notna(linha[c]): return linha[c] != linha['SALDOANTERIOR']
            return False
        
        df_lib['dif_saldo'] = df_lib.apply(contagem_dif_saldo, axis=1)
        condicao_final = df_lib[(df_lib['duas_contagens_iguais']) & (df_lib['dif_saldo'])]
        percent_final = (len(condicao_final) / total_enderecos) * 100

    totalnao=total_enderecos-enderecos_liberados
    return {
        'total_enderecos': total_enderecos,
        'enderecos_liberados': enderecos_liberados,
        'totalnao':totalnao,
        'percent_liberados': round(percent_liberados, 2),
        'percent_3_contagem': round(perc_3, 2),
        'percent_2_contagem': round(perc_2, 2),
        'percent_1_contagem': round(perc_1, 2),
        'percent_divergencia_com_duas_contagens': round(percent_final, 2),
        'totalItemsCounted':totalItemsCounted,
        'countingSpeed':countingSpeed
    }

if __name__ == "__main__":
    import uvicorn
    # Reload=True ajuda muito no desenvolvimento
    uvicorn.run("ccc:app", host="0.0.0.0", port=8000, reload=True)







