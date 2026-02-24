## ----- IMPORTANDO BIBLIOTECAS -----
import pandas as pd
import os
from datetime import datetime
import numpy as np
from nexus_v1.funcoes import ler_arquivo
from utils import conectar_banco

## ----- LOCALIZANDO INCONSISTÊNCIAS NO RELATÓRIO DO TOTALBUS -----

def apontamento_incosistencias(df_totalbus):

    df_totalbus_diferencas_c = df_totalbus[
        (df_totalbus['STATUS BILHETE'] == 'C') &
        (
            (df_totalbus['AGENCIA ORIGINAL'].isna()) | 
            (df_totalbus['DATA HORA VENDA PARA CANC.'].isna())
        )
    ][['Origem_arquivo', 'EMPRESA', 'NUMERO BILHETE', 'DATA HORA VENDA', 'STATUS BILHETE', 'TOTAL DO BILHETE', 'AGENCIA ORIGINAL', 'ID TRANSACAO ORIGINAL', 'DATA HORA VENDA PARA CANC.', 'AGENCIA EMISSORA']]

    df_totalbus_vendas = df_totalbus[df_totalbus['STATUS BILHETE'] == 'V'][['EMPRESA', 'NUMERO BILHETE', 'DATA HORA VENDA', 'AGENCIA ORIGINAL', 'ID TRANSACAO ORIGINAL']].rename(columns={'EMPRESA': 'EMPRESA_v', 'NUMERO BILHETE': 'NUMERO BILHETE_v', 'DATA HORA VENDA': 'DATA HORA VENDA_v', 'AGENCIA ORIGINAL': 'AGENCIA ORIGINAL_v', 'ID TRANSACAO ORIGINAL': 'ID TRANSACAO ORIGINAL_v'})

    df_apontamento = pd.merge(
        df_totalbus_diferencas_c,
        df_totalbus_vendas,
        left_on=['EMPRESA', 'NUMERO BILHETE', 'AGENCIA EMISSORA'],
        right_on=['EMPRESA_v', 'NUMERO BILHETE_v', 'AGENCIA ORIGINAL_v'],
        how='left'
    )

    df_apontamento['ID TRANSACAO ORIGINAL'] = df_apontamento['ID TRANSACAO ORIGINAL'].astype(str)
    df_apontamento['ID TRANSACAO ORIGINAL_v'] = df_apontamento['ID TRANSACAO ORIGINAL_v'].astype(str)

    return df_apontamento

## ----- PROCESSAMENTO DAS VENDAS -----

def processamento_totalbus(caminho_totalbus):

    '''
    Processa arquivos de vendas e cancelados do TOTALBUS de um diretório, concatenando-os
    em um único DataFrame e tratando os tipos de dados.

    Parâmetros:
    caminho_totalbus: O caminho do diretório contendo os arquivos
                                  de vendas da Embarca (CSV ou Excel).
    
    Retorna:
    pd.DataFrame: Um DataFrame consolidado com os dados processados.
    '''

    engine = conectar_banco()

    query = '''
        SELECT *
        FROM stg_totalbus
    '''

    df_totalbus = pd.read_sql(query, engine)

    ## ajustes
    df_totalbus.rename(columns={'NOME_EMPRESA': 'EMPRESA', 'Origem': 'Origem_arquivo'}, inplace=True)

    ## definindo tipos de datas

    df_totalbus['DATA HORA VENDA'] = pd.to_datetime(df_totalbus['DATA HORA VENDA'], errors='coerce', dayfirst=True).dt.floor('D')

    # Identificado um erro ao tratar a coluna DATA HORA VENDA PARA CANC., está sendo considerado a DATA HORA VENDA, refletindo em uma projeção incorreta. Inicialmente, para não interferir o fluxo do CONTAS A RECEBER, projetaremos corretamente apenas os registros após as vendas de NOV25.

    df_totalbus['DATA HORA VENDA PARA CANC.'] = pd.to_datetime(df_totalbus['DATA HORA VENDA PARA CANC.'], errors='coerce', format='%d-%m-%Y').dt.normalize()

    # definindo o corte da data
    corte_novembro_2025 = datetime(2025, 11, 1)

    # definindo a condição
    condicao_antiga = (df_totalbus['DATA HORA VENDA PARA CANC.'] < corte_novembro_2025)

    # realizando o np.where, considerando a condição
    df_totalbus['DATA HORA VENDA PARA CANC.'] = np.where(
        condicao_antiga,
        df_totalbus['DATA HORA VENDA'],
        df_totalbus['DATA HORA VENDA PARA CANC.']
    )

    ## definindo tipos de valores
    colunas_tipo_valor = ['TARIFA', 'PEDAGIO', 'TAXA_EMB', 'VALOR MULTA', 'TOTAL DO BILHETE']

    for c in colunas_tipo_valor:
        df_totalbus[c] = df_totalbus[c].astype(str).str.replace(',', '.', regex=False).astype(float)

    ## definindo se o cancelamento foi efetuado no mês da venda
    df_totalbus['Cancelamento_Mesmo_Mes'] = (
        df_totalbus['DATA HORA VENDA'].dt.to_period('M') ==
        df_totalbus['DATA HORA VENDA PARA CANC.'].dt.to_period('M')
    ).astype(int)

    ## definindo valores negativos nos cancelamentos
    condicional_negativar = df_totalbus['STATUS BILHETE'] == 'C'

    colunas_negativar = ['TARIFA', 'PEDAGIO', 'TAXA_EMB', 'TOTAL DO BILHETE']

    for c in colunas_negativar:
        df_totalbus.loc[condicional_negativar, c] = -df_totalbus.loc[condicional_negativar, c]

    diferencas = apontamento_incosistencias(df_totalbus)

    return df_totalbus, diferencas