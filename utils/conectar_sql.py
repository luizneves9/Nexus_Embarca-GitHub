## Função de conexão ao banco de dados PostgreSQL

import urllib.parse
import os
from sqlalchemy import create_engine
from dotenv import load_dotenv

_engine = None

def conectar_banco():
    global _engine
    if _engine is None:

        load_dotenv()

        usuario = os.getenv("DB_USER")
        senha = os.getenv("DB_PASS")
        host = os.getenv("DB_HOST")
        porta = os.getenv("DB_PORT")
        database = os.getenv("DB_NAME")

        if not all([usuario, senha, host, porta, database]):
            raise EnvironmentError(
                "ERRO: Configurações de banco de dados não encontradas."
                "Certifique-se de que o arquivo .env existe e está preenchido."
            )

        senha_tratada = urllib.parse.quote_plus(senha) # type: ignore
        url_conexao = f'postgresql://{usuario}:{senha_tratada}@{host}:{porta}/{database}'
        
        _engine = create_engine(url_conexao, echo=False)

    return _engine

