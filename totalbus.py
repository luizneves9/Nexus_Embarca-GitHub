## ----- IMPORTANDO BIBLIOTECAS -----
import pandas as pd
import os
from datetime import datetime
import numpy as np
from funcoes import ler_arquivo

## ----- LOCALIZANDO INCONSISTÊNCIAS NO RELATÓRIO DO TOTALBUS -----

def apontamento_incosistencias(df_totalbus):

    df_totalbus_diferencas_c = df_totalbus[
        (df_totalbus['STATUS BILHETE'] == 'C') &
        (
            (df_totalbus['AGENCIA ORIGINAL'].isna()) | 
            (df_totalbus['DATA HORA VENDA PARA CANC.'].isna())
        )
    ][['Origem', 'EMPRESA', 'NUMERO BILHETE', 'DATA HORA VENDA', 'STATUS BILHETE', 'TOTAL DO BILHETE', 'AGENCIA ORIGINAL', 'ID TRANSACAO ORIGINAL', 'DATA HORA VENDA PARA CANC.', 'AGENCIA EMISSORA']]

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

    ## definindo colunas
    colunas = ['EMPRESA', 'NUMERO BILHETE', 'DATA HORA VENDA', 'STATUS BILHETE', 'TARIFA', 'PEDAGIO', 'TAXA_EMB',
                        'TOTAL DO BILHETE', 'FORMA PAGAMENTO 1', 'AGENCIA ORIGINAL', 'ID TRANSACAO ORIGINAL', 'NOME PASSAGEIRO',
                        'VALOR MULTA', 'DATA HORA VIAGEM', 'DATA HORA VENDA PARA CANC.', 'AGENCIA EMISSORA']

    ## criando uma lista vazia para armazenamento
    lista_totalbus = []

    caminhos_arquivos = [
        os.path.join(caminho_totalbus, f) for f in os.listdir(caminho_totalbus) if f.endswith(('.csv', '.xls', '.xlsx'))
    ]

    ## realizando o looping dentro do diretório
    for caminho in caminhos_arquivos:
        try:
            df_temp = ler_arquivo(caminho, colunas)
            if df_temp is not None:
                lista_totalbus.append(df_temp)
        except Exception as e:
            print(f'SISTEMA: Erro ao processar o arquivo {os.path.basename(caminho)}. ({e})')

    ## agrupando todos os arquivos em um único dataframe
    try:
        if lista_totalbus:

            ## concatenando/agrupando todos os arquivos presente na lista
            df_totalbus = pd.concat(lista_totalbus, ignore_index=True)

        else:
            print('AVISO: Nenhum arquivo foi encontrato na pasta de vendas do Totalbus.')

    except Exception as e:
        print(f'AVISO: Erro ao agrupar os arquivos de vendas do Totalbus. ({e})')
    
    ## removendo linhas vazias
    df_totalbus.dropna(how='all', inplace=True)

    ## definição do nome de cada empresa baseado em seu código
    definicao_empresas = {
        1: 'Viacao Garcia',
        3: 'Princesa do Ivai',
        6: 'Brasil Sul',
        17: 'Santo Anjo'
    }

    df_totalbus['NOME_EMPRESA'] = df_totalbus['EMPRESA'].map(definicao_empresas)

    ## definindo tipos de datas

    df_totalbus['DATA HORA VENDA'] = pd.to_datetime(df_totalbus['DATA HORA VENDA'], errors='coerce', dayfirst=True).dt.floor('D')

    # Identificado um erro ao tratar a coluna DATA HORA VENDA PARA CANC., está sendo considerado a DATA HORA VENDA, refletindo em uma projeção incorreta. Inicialmente, para não interferir o fluxo do CONTAS A RECEBER, projetaremos corretamente apenas os registros após as vendas de NOV25.

    # definindo o formato de data em uma coluna temporária
    df_temp_date = df_totalbus['DATA HORA VENDA PARA CANC.'].astype(str).str.strip()

    # convertendo para data a coluna que possuí dados em DD/MM/YYYY HH:MM
    df_totalbus['DATA HORA VENDA PARA CANC._dt'] = pd.to_datetime(
        df_temp_date,
        format='%d/%m/%Y %H:%M',
        errors='coerce'
    )

    # convertendo para data a coluna que possuí dados em DD-MM-YYYY HH:MM
    mask_nat_1 = df_totalbus['DATA HORA VENDA PARA CANC._dt'].isna()
    df_totalbus.loc[mask_nat_1, 'DATA HORA VENDA PARA CANC._dt'] = pd.to_datetime(
        df_temp_date[mask_nat_1],
        format='%d-%m-%Y %H:%M:%S',
        errors='coerce'
    )

    # convertendo para data a coluna que possuí dados em DD/MM/YYYY
    mask_nat_2 = df_totalbus['DATA HORA VENDA PARA CANC._dt'].isna()
    df_totalbus.loc[mask_nat_2, 'DATA HORA VENDA PARA CANC._dt'] = pd.to_datetime(
        df_temp_date[mask_nat_2],
        format='%d/%m/%Y',
        errors='coerce'
    )

    # convertendo para data a coluna que possuí dados em DD-MM-YYYY
    mask_nat_3 = df_totalbus['DATA HORA VENDA PARA CANC._dt'].isna()
    df_totalbus.loc[mask_nat_3, 'DATA HORA VENDA PARA CANC._dt'] = pd.to_datetime(
        df_temp_date[mask_nat_3],
        format='%d-%m-%Y',
        errors='coerce'
    )

    # normalizando a data
    df_totalbus['DATA HORA VENDA PARA CANC._dt'] = df_totalbus['DATA HORA VENDA PARA CANC._dt'].dt.normalize()

    # definindo o corte da data
    corte_novembro_2025 = datetime(2025, 11, 1)

    # definindo a condição
    condicao_antiga = (df_totalbus['DATA HORA VENDA PARA CANC._dt'] < corte_novembro_2025)

    # realizando o np.where, considerando a condição
    df_totalbus['DATA HORA VENDA PARA CANC.'] = np.where(
        condicao_antiga,
        df_totalbus['DATA HORA VENDA'],
        df_totalbus['DATA HORA VENDA PARA CANC._dt']
    )

    # excluindo coluna temporária
    df_totalbus.drop(columns=['DATA HORA VENDA PARA CANC._dt'], inplace=True)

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