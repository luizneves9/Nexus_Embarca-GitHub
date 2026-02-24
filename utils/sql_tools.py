## Função para validar a importação dos arquivos para o banco de dados SQL

from sqlalchemy import text

# Função para registrar o nome do arquivo na tabela de controle de importacao
def registrar_importacao(engine, tabela, nome_arquivo, status='Sucesso'):
        """Salvar o nome do arquivo no banco."""
        query = text(f"INSERT INTO {tabela} (nome_arquivo, status) VALUES (:nome, :status)")
        with engine.connect() as conn:
                conn.execute(query, {"nome": nome_arquivo, "status": status})
                conn.commit()

# Função para verificar se o arquivo já consta na base de dados            
def obter_arquivos_importados(engine, tabela):
        query = text(f"SELECT DISTINCT nome_arquivo FROM {tabela}")
        with engine.connect() as conn:
                result = conn.execute(query).fetchall()
                return {row[0] for row in result}
        
# Função para gerar logs
def registrar_log_db(engine, nivel, arquivo, mensagem, detalhe=None):
        query = text("""
                INSERT INTO log_sistema (nivel, arquivo, mensagem, detalhe_erro)
                VALUES (:nivel, :arquivo, :mensagem, :detalhe)
        """)
        with engine.connect() as conn:
                conn.execute(query, {
                        "nivel": nivel,
                        "arquivo": arquivo,
                        "mensagem": mensagem,
                        "detalhe": detalhe
                })
                conn.commit()

# Função para listar os arquivos da tabela
def listar_nome_arquivos(engine, tabela, coluna):
        query = text(f'SELECT DISTINCT "{coluna}" FROM {tabela} ORDER BY "{coluna}"')
        with engine.connect() as conn:
                result = conn.execute(query).fetchall()
                return [row[0] for row in result]
        
