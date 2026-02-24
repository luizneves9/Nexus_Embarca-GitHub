## ----- IMPORTANDO BIBLIOTECAS -----

import pandas as pd
import numpy as np
from datetime import datetime
from nexus_v1.totalbus import processamento_totalbus
from nexus_v1.embarca_vendas import processamento_embarca_vendas
from nexus_v1.embarca_repasse import processamento_repasses
from nexus_v1.funcoes import agrupamento_merge
from nexus_v1.projecao import processando_projecao
import os

## ----- DEFININDO DIRETÓRIOS -----

start_time = datetime.now()
print(f'[SISTEMA]: Iniciando o sistema Nexus!')

caminho_base = os.path.dirname(os.path.abspath(__file__))

caminho_banco_itau_vgl = os.path.join('Banco/Banco Itaú/Viação Garcia')
caminho_banco_itau_ep = os.path.join('Banco/Banco Itaú/Princesa do Ivaí')
caminho_banco_itau_bs = os.path.join(caminho_base, 'Banco/Banco Itaú/Brasil Sul')
caminho_banco_itau_sa = os.path.join(caminho_base, 'Banco/Banco Itaú/Santo Anjo')
caminho_embarca_repasse = os.path.join(caminho_base, 'Embarca_Repasse')
caminho_embarca_vendas = os.path.join(caminho_base, 'Embarca_Vendas')
caminho_totalbus = os.path.join(caminho_base, 'Totalbus')
caminho_tx_conveniencia = os.path.join(caminho_base, 'Tabela Tx Conv.xlsx')
caminho_relatorio_final_compra = os.path.join(caminho_base, 'Relatorio Final/Data de Lancamento')
caminho_relatorio_final_projecao = os.path.join('Relatorio Final/Data de Projecao')
caminho_relatorio_final_resumo = os.path.join(caminho_base, 'Relatorio Final/Resumo de Valores')
caminho_relatorio_final_cobranca_data_venda_total = os.path.join(caminho_base, 'Relatorio Final/Relatorios de Cobranca/Data da Venda/Total')
caminho_relatorio_final_cobranca_data_projecao_total = os.path.join(caminho_base, 'Relatorio Final/Relatorios de Cobranca/Data de Projecao/Total')
caminho_relatorio_final_cobranca_data_venda_periodo = os.path.join(caminho_base, 'Relatorio Final/Relatorios de Cobranca/Data da Venda/Periodo')
caminho_relatorio_final_cobranca_data_projecao_periodo = os.path.join(caminho_base, 'Relatorio Final/Relatorios de Cobranca/Data de Projecao/Periodo')
caminho_relatorio_final_chargeback = os.path.join(caminho_base, 'Relatorio Final/Chargeback')

## ----- CARREGANDO TX DE CONVENIÊNCIA -----

time1 = datetime.now()
print(f'[SISTEMA] - [Tx. Conv.]: Iniciando carregamento da taxa de conveniência.')

try:
    df_taxa_conveniencia = pd.read_excel(caminho_tx_conveniencia)
except Exception as e:
    print(f'AVISO: Erro ao carregar a planilha de taxa de conveniência... ({e})')

time2 = datetime.now()
print(f'[SISTEMA] - [Tx. Conv.]: Fim do processamento da taxa de conveniência (Tempo: {time2 - time1}).')

## ----- PROCESSAMENTO DAS VENDAS E CANCELAMENTO -----

time1 = datetime.now()
print(f'[SISTEMA] - [df_totalbus]: Iniciando carregamento do df_totalbus.')

df_totalbus, diferencas = processamento_totalbus(caminho_totalbus)

time2 = datetime.now()
print(f'[SISTEMA] - [df_totalbus]: Fim do carregamento do df_totalbus.(Tempo: {time2 - time1})')

time1 = datetime.now()
print(f'[SISTEMA] - [df_embarca_vendas]: Iniciando carregamento do df_embarca_vendas.')

df_embarca_vendas, diferencas_embarca_v = processamento_embarca_vendas(caminho_embarca_vendas)

time2 = datetime.now()
print(f'[SISTEMA] - [df_embarca_vendas]: Fim do carregamento do df_embarca_vendas (Tempo: {time2 - time1}).')

## ----- APONTANDO DIFERENÇAS -----

if diferencas.shape[0] != 0:
    print('\nSISTEMA: Há registros do TOTALBUS sem dados em algumas colunas:')
    print(diferencas.to_string())

if diferencas_embarca_v.shape[0] != 0:
    print('\nSISTEMA: Há registros do EMBARCA VENDAS sem dados em algumas colunas:')
    print(diferencas_embarca_v.to_string())

## ----- TRATANDO DADOS -----

## tratando 'DATA HORA VENDA PARA CANC.' das vendas

temp_series = df_totalbus.apply(
    lambda row: row['DATA HORA VENDA'] if row['STATUS BILHETE'] == 'V' else pd.NaT,
    axis=1
)

df_totalbus['DATA HORA VENDA PARA CANC.'] = df_totalbus['DATA HORA VENDA PARA CANC.'].fillna(temp_series)

## ----- AGRUPANDO TABELAS DO TOTALBUS COM A TAXA DE CONVENIÊNCIA -----

df_totalbus = agrupamento_merge(
    df_totalbus,
    df_taxa_conveniencia,
    'DATA HORA VENDA PARA CANC.',
    'Data',
    'left',
    'Data'
)

df_totalbus['% Tx Conv'] = df_totalbus['% Tx Conv'] / 100
df_totalbus['VALOR MULTA'] = df_totalbus['VALOR MULTA'].fillna(0)

## ----- AGRUPANDO TABELAS DO TOTALBUS COM EMBARCA VENDAS -----

df_totalbus['DATA HORA VENDA PARA CANC.'] = pd.to_datetime(df_totalbus['DATA HORA VENDA PARA CANC.'], errors='coerce')
df_totalbus['ID TRANSACAO ORIGINAL'] = df_totalbus['ID TRANSACAO ORIGINAL'].astype(str)
df_embarca_vendas['Data da Compra'] = pd.to_datetime(df_embarca_vendas['Data da Compra'], errors='coerce')
df_embarca_vendas['ID do Bilhete'] = df_embarca_vendas['ID do Bilhete'].astype(str)

df_totalbus['DATA HORA VENDA PARA CANC.'] = pd.to_datetime(df_totalbus['DATA HORA VENDA PARA CANC.'])
df_embarca_vendas['Data da Compra'] = pd.to_datetime(df_embarca_vendas['Data da Compra'])

df_totalbus = df_totalbus.sort_values(by='DATA HORA VENDA PARA CANC.', kind='stable')
df_embarca_vendas = df_embarca_vendas.sort_values(by='Data da Compra', kind='stable')

tolerancia = pd.Timedelta('1 day')

df_embarca_vendas.rename(columns={'Data da Compra': 'Data da Venda'}, inplace=True)

df_totalbus = pd.merge_asof(
    df_totalbus,
    df_embarca_vendas,
    left_on='DATA HORA VENDA PARA CANC.',
    right_on='Data da Venda',
    left_by=['EMPRESA', 'ID TRANSACAO ORIGINAL'],
    right_by=['Operadora', 'ID do Bilhete'],
    direction='nearest',
    tolerance=tolerancia
)

df_totalbus.drop(columns=['Operadora', 'ID do Bilhete', 'Status'], inplace=True)
df_totalbus['Data da Venda'] = df_totalbus['Data da Venda'].fillna(df_totalbus['DATA HORA VENDA PARA CANC.'])

## ----- TRATANDO PARCELAS NÃO LOCALIZADAS -----

df_totalbus['parcelas'] = df_totalbus['parcelas'].fillna(1)

## ----- PROJETANDO AS PARCELAS -----

time1 = datetime.now()
print(f'[SISTEMA] - [df_projecao]: Iniciando carregamento do df_projecao.')

df_projecao = processando_projecao(df_totalbus)

time2 = datetime.now()
print(f'[SISTEMA] - [df_projecao]: Fim do carregamento do df_projecao (Tempo: {time2 - time1}).')

## ----- CARREGANDO REPASSES DA EMBARCA -----

time1 = datetime.now()
print(f'[SISTEMA] - [df_embarca]: Iniciando carregamento do df_embarca.')

df_embarca, diferencas_embarca_r, df_chargeback = processamento_repasses(caminho_embarca_repasse, df_embarca_vendas, df_totalbus)

time2 = datetime.now()
print(f'[SISTEMA] - [df_embarca]: Fim do carregamento do df_embarca (Tempo: {time2 - time1}).')

## ----- APONTANDO DIFERENÇAS DO RELATÓRIO DE REPASSES DA EMBARCA -----

if diferencas_embarca_r.shape[0] != 0:
    diferencas_embarca_r = diferencas_embarca_r[['Operadora', 'ID do Bilhete', 'Forma de pagamento', 'Canal', 'Status', 'Data da Compra', 'Data do Cancelamento', 'parcelas pagas', 'Origem']]
    print('\nSISTEMA: Há registros da Embarca sem dados em algumas colunas:')
    print(diferencas_embarca_r.to_string())

## ----- RENOMEANDO E AGRUPANDO TOTALBUS E EMBARCA -----

df_projecao_renomear = {
    'EMPRESA': 'Nome da Empresa',
    'Origem_arquivo': 'Origem',
    'NUMERO BILHETE': 'Bilhete',
    'STATUS BILHETE': 'Status',
    'ID TRANSACAO ORIGINAL': 'ID Transacao',
    'NOME PASSAGEIRO': 'Nome do Passageiro',
    'VALOR MULTA': 'Multa',
    'DATA HORA VENDA PARA CANC.': 'Data da Compra',
    'NOME_EMPRESA': 'Nome da Empresa',
    '% Tx Conv': 'Taxa de Conv. (%)',
    'Metodo de pagamento': 'Metodo de Pagamento',
    'parcelas': 'Parcelas',
    'PARCELA_ATUAL': 'Parcela Atual',
    'Data de Lancamento': 'Data de Lancamento',
    'Observacao': 'Observacao',
    'DATA_PROJECAO': 'Data Projecao',
    'CANAL_VENDA': 'Canal',
    'PERCENTUAL_COMISSAO': 'Percentual de Comissao',
    'TARIFA_PARCELA': 'Tarifa_Parcela',
    'TAXA_CONV_PARCELA': 'Taxa de Conv._Parcela',
    'TAXAS_PARCELA': 'Taxas_Parcela',
    'COMISSAO_PARCELA': 'Comissao_Parcela',
    'TOTAL_BILHETE_PARCELA': 'Total do Bilhete_Parcela',
    'TOTAL_VENDA_PARCELA': 'Total da Venda_Parcela',
    'Seguro_Parcela': 'Seguro_Parcela',
     'TOTAL_REPASSE_PARCELA': 'Total do Repasse_Parcela'
}

df_embarca_renomear = {
    'Operadora': 'Nome da Empresa',
    'ID do Bilhete': 'ID Transacao',
    'Nº do Sistema': 'Bilhete',
    'Forma de pagamento': 'Metodo de Pagamento',
    'Canal': 'Canal',
    'Nome do passageiro': 'Nome do Passageiro',
    'Status': 'Status',
    'Data da Compra': 'Data da Compra',
    'Tarifa': 'Tarifa_Parcela',
    'Taxas': 'Taxas_Parcela',
    'Valor Total': 'Total do Bilhete_Parcela',
    'Parcelas': 'Parcelas',
    'Taxa de conveniência': 'Taxa de Conv._Parcela',
    'Comissão': 'Comissao_Parcela',
    'Multa': 'Multa',
    'Repasse Seguro Parcela': 'Seguro_Parcela',
    'Obs': 'Observacao',
    'Parcela_Atual': 'Parcela Atual',
    'Data de Lancamento': 'Data de Lancamento',
    'Taxa de Conv. (%)': 'Taxa de Conv. (%)',
    'Percentual de Comissao': 'Percentual de Comissao',
    'Total da Venda': 'Total da Venda_Parcela',
    'Repasse_liquido_inv': 'Total do Repasse_Parcela',
    'Repasse_liquido_com_seguro_inv': 'Total do Repasse com Seguro_Parcela',
    'Data_Projecao': 'Data Projecao'
}

df_projecao.rename(columns=df_projecao_renomear, inplace=True)
df_embarca.rename(columns=df_embarca_renomear, inplace=True)

df_projecao['Base'] = 'Totalbus'
df_projecao['Metodo de Pagamento_V'] = df_projecao['Metodo de Pagamento']
df_projecao['Sequencial'] = df_projecao['Parcela Atual']
df_projecao['Parcela Referente'] = df_projecao['Parcela Atual']
df_projecao['Venda Localizada'] = ''
df_projecao['Data de Recebimento'] = ''
df_projecao['Data BPE'] = df_projecao['Data da Compra']
df_projecao['Total do Repasse com Seguro_Parcela'] = df_projecao['Total do Repasse_Parcela']
df_projecao['Data BPE'] = df_projecao['Data BPE'].fillna(df_projecao['Data da Compra'])
df_projecao['Tipo'] = 'Automatico'

df_embarca['Base'] = 'Embarca'
df_embarca['Data da Venda'] = df_embarca['Data da Compra']
df_embarca['Data BPE'] = df_embarca['Data BPE'].fillna(df_embarca['Data da Compra'])

df_agrupado = pd.concat(
    [
        df_projecao[['Origem', 'Base', 'Tipo', 'Nome da Empresa', 'Bilhete', 'ID Transacao', 'Status', 'Data da Compra', 'Data da Venda', 'Data BPE', 'Data de Lancamento', 'Nome do Passageiro',
                     'Metodo de Pagamento_V', 'Parcelas', 'Parcela Atual', 'Parcela Referente', 'Sequencial', 'Data Projecao', 'Taxa de Conv. (%)', 'Canal', 'Percentual de Comissao',
                     'Tarifa_Parcela', 'Taxas_Parcela', 'Total do Bilhete_Parcela', 'Taxa de Conv._Parcela', 'Total da Venda_Parcela',
                     'Comissao_Parcela', 'Multa', 'Total do Repasse_Parcela', 'Seguro_Parcela', 'Total do Repasse com Seguro_Parcela', 'Observacao', 'Venda Localizada', 'Data de Recebimento']],
        df_embarca[['Origem', 'Base', 'Tipo', 'Nome da Empresa', 'Bilhete', 'ID Transacao', 'Status', 'Data da Compra', 'Data da Venda', 'Data BPE', 'Data de Lancamento', 'Nome do Passageiro',
                     'Metodo de Pagamento_V', 'Parcelas', 'Parcela Atual', 'Parcela Referente', 'Sequencial', 'Data Projecao', 'Taxa de Conv. (%)', 'Canal', 'Percentual de Comissao',
                     'Tarifa_Parcela', 'Taxas_Parcela', 'Total do Bilhete_Parcela', 'Taxa de Conv._Parcela', 'Total da Venda_Parcela',
                     'Comissao_Parcela', 'Multa', 'Total do Repasse_Parcela', 'Seguro_Parcela', 'Total do Repasse com Seguro_Parcela', 'Observacao', 'Venda Localizada', 'Data de Recebimento']]
    ], ignore_index=True
)

saldo_por_id_data = df_agrupado.groupby(['Nome da Empresa', 'ID Transacao', 'Data Projecao'])['Total do Repasse_Parcela'].sum().reset_index()
saldo_por_id_data.rename(columns={'Total do Repasse_Parcela': 'Saldo'}, inplace=True)
saldo_total = df_agrupado.groupby(['Nome da Empresa', 'ID Transacao'])['Total do Repasse_Parcela'].sum().reset_index()
saldo_total.rename(columns={'Total do Repasse_Parcela': 'Saldo_Total'}, inplace=True)
saldo_status_periodo = df_agrupado.groupby(['Nome da Empresa', 'ID Transacao', 'Data Projecao', 'Status'])['Total do Repasse_Parcela'].sum().reset_index()
saldo_status_periodo.rename(columns={'Total do Repasse_Parcela': 'Saldo_Status'}, inplace=True)
saldo_status_total = df_agrupado.groupby(['Nome da Empresa', 'ID Transacao', 'Status'])['Total do Repasse_Parcela'].sum().reset_index()
saldo_status_total.rename(columns={'Total do Repasse_Parcela': 'Saldo_Status_Total'}, inplace=True)
df_agrupado = pd.merge(df_agrupado, saldo_por_id_data, how='left', on=['Nome da Empresa', 'ID Transacao', 'Data Projecao'])
df_agrupado = pd.merge(df_agrupado, saldo_total, how='left', on=['Nome da Empresa', 'ID Transacao'])
df_agrupado = pd.merge(df_agrupado, saldo_status_periodo, how='left', on=['Nome da Empresa', 'ID Transacao', 'Data Projecao', 'Status'])
df_agrupado = pd.merge(df_agrupado, saldo_status_total, how='left', on=['Nome da Empresa', 'ID Transacao', 'Status'])

## ----- SALVAMENTO DO DF_AGRUPADO DE FORMA FRACIONADA -----

## definindo o nome geral dos arquivos
nome_base_arquivo_venda = 'conciliacao_geral-v'
nome_base_arquivo_proj = 'conciliacao_geral-p'
nome_base_arquivo_recebimento = 'conciliacao_geral-r'
nome_base_arquivo_cobranca_venda_total = 'conciliacao_geral-cobranca-v_total'
nome_base_arquivo_cobranca_projecao_total = 'conciliacao_geral-cobranca-p_total'
nome_base_arquivo_cobranca_venda_periodo = 'conciliacao_geral-cobranca-v_periodo'
nome_base_arquivo_cobranca_projecao_periodo = 'conciliacao_geral-cobranca-p_periodo'

## filtrando os dataframes com saldo != 0,00 para cobrar o cliente
df_cobranca_total = df_agrupado[
    (df_agrupado['Saldo'].abs() >= 0.01) &
    (df_agrupado['Saldo_Total'].abs() >= 0.01)
].copy()

df_cobranca_periodo = df_agrupado[
    (df_agrupado['Saldo'].abs() >= 0.01)
].copy()

## agrupando os DataFrames pela DATA PROJECAO e DATA DA COMPRA
grupo_por_mes_projecao = df_agrupado.groupby(df_agrupado['Data Projecao'].dt.to_period('M'))
grupo_por_mes_venda = df_agrupado.groupby(df_agrupado['Data de Lancamento'].dt.to_period('M'))
grupo_por_mes_projecao_cobranca_total = df_cobranca_total.groupby(df_cobranca_total['Data Projecao'].dt.to_period('M'))
grupo_por_mes_venda_cobranca_total = df_cobranca_total.groupby(df_cobranca_total['Data de Lancamento'].dt.to_period('M'))
grupo_por_mes_projecao_cobranca_periodo = df_cobranca_periodo.groupby(df_cobranca_periodo['Data Projecao'].dt.to_period('M'))
grupo_por_mes_venda_cobranca_periodo = df_cobranca_periodo.groupby(df_cobranca_periodo['Data de Lancamento'].dt.to_period('M'))

time1 = datetime.now()
print(f'[SISTEMA] - [Salvamento]: Iniciando salvamento.')

## salvando pela data do lançamento
for periodo, df_grupo in grupo_por_mes_venda:
    ano_mes_str = periodo.strftime('%Y_%m')

    nome_arquivo_completo = f'{nome_base_arquivo_venda}_{ano_mes_str}.csv'

    caminho_arquivo_completo = os.path.join(caminho_relatorio_final_compra, nome_arquivo_completo)

    ## salvando relatórios
    try:
        df_grupo.to_csv(caminho_arquivo_completo, sep=';', decimal=',', index=False)
        print(f'SISTEMA: Salvo {len(df_grupo)} registros para {nome_arquivo_completo}')
    except Exception as e:
        print(f'AVISO: Erro ao salvar o arquivo {nome_arquivo_completo}: {e}')

## salvando o dataframe de cobranca pela data do lançamento com diferença no saldo total
for periodo, df_grupo in grupo_por_mes_venda_cobranca_total:
    ano_mes_str = periodo.strftime('%Y_%m')

    nome_arquivo_completo = f'{nome_base_arquivo_cobranca_venda_total}_{ano_mes_str}.csv'

    caminho_arquivo_completo = os.path.join(caminho_relatorio_final_cobranca_data_venda_total, nome_arquivo_completo)

    ## salvando relatórios
    try:
        df_grupo.to_csv(caminho_arquivo_completo, sep=';', decimal=',', index=False)
        print(f'SISTEMA: Salvo {len(df_grupo)} registros para {nome_arquivo_completo}')
    except Exception as e:
        print(f'AVISO: Erro ao salvar o arquivo {nome_arquivo_completo}: {e}')

## salvando o dataframe de cobranca pela data do lançamento com diferença apenas no saldo do período
for periodo, df_grupo in grupo_por_mes_venda_cobranca_periodo:
    ano_mes_str = periodo.strftime('%Y_%m')

    nome_arquivo_completo = f'{nome_base_arquivo_cobranca_venda_periodo}_{ano_mes_str}.csv'

    caminho_arquivo_completo = os.path.join(caminho_relatorio_final_cobranca_data_venda_periodo, nome_arquivo_completo)

    ## salvando relatórios
    try:
        df_grupo.to_csv(caminho_arquivo_completo, sep=';', decimal=',', index=False)
        print(f'SISTEMA: Salvo {len(df_grupo)} registros para {nome_arquivo_completo}')
    except Exception as e:
        print(f'AVISO: Erro ao salvar o arquivo {nome_arquivo_completo}: {e}')

## salvando o dataframe de cobranca pela data de projecao com diferença no saldo total
for periodo, df_grupo in grupo_por_mes_projecao_cobranca_total:
    ano_mes_str = periodo.strftime('%Y_%m')

    nome_arquivo_completo = f'{nome_base_arquivo_cobranca_projecao_total}_{ano_mes_str}.csv'

    caminho_arquivo_completo = os.path.join(caminho_relatorio_final_cobranca_data_projecao_total, nome_arquivo_completo)

    ## salvando relatórios
    try:
        df_grupo.to_csv(caminho_arquivo_completo, sep=';', decimal=',', index=False)
        print(f'SISTEMA: Salvo {len(df_grupo)} registros para {nome_arquivo_completo}')
    except Exception as e:
        print(f'AVISO: Erro ao salvar o arquivo {nome_arquivo_completo}: {e}')

## salvando o dataframe de cobranca pela data de projecao com diferença apenas no saldo do período
for periodo, df_grupo in grupo_por_mes_projecao_cobranca_periodo:
    ano_mes_str = periodo.strftime('%Y_%m')

    nome_arquivo_completo = f'{nome_base_arquivo_cobranca_projecao_periodo}_{ano_mes_str}.csv'

    caminho_arquivo_completo = os.path.join(caminho_relatorio_final_cobranca_data_projecao_periodo, nome_arquivo_completo)

    ## salvando relatórios
    try:
        df_grupo.to_csv(caminho_arquivo_completo, sep=';', decimal=',', index=False)
        print(f'SISTEMA: Salvo {len(df_grupo)} registros para {nome_arquivo_completo}')
    except Exception as e:
        print(f'AVISO: Erro ao salvar o arquivo {nome_arquivo_completo}: {e}')

## salvando o dataframe de resumo de empresa + data projecao + valores + intrução de implantação

## filtrando os do df agrupado e criando uma cópia
df_resumo = df_agrupado[['Base', 'Nome da Empresa', 'Data de Lancamento', 'Parcela Atual', 'Data Projecao', 'Total do Bilhete_Parcela', 'Taxa de Conv._Parcela', 'Comissao_Parcela', 'Multa', 'Total do Repasse_Parcela']]

df_resumo = df_resumo[df_resumo['Base'] == 'Totalbus']

## zerando os valores de multa das parcelas que não são a primeira
condicional = df_resumo['Parcela Atual'] != 1
df_resumo.loc[condicional, 'Multa'] = 0

## ajustando a data para mes/ano
df_resumo['Data de Lancamento'] = df_resumo['Data de Lancamento'].dt.to_period('M')
df_resumo['Data Projecao'] = df_resumo['Data Projecao'].dt.to_period('M')

## agrupando os relatórios por empresa e data de lancamento
df_agrupado_teste = df_resumo.groupby(['Nome da Empresa', 'Data de Lancamento'])

## renomeando colunas
df_resumo.rename(columns={
    'Data Projecao': 'Data de Vencimento',
    'Total do Bilhete_Parcela': 'Total do Bilhete',
    'Taxa de Conv._Parcela': 'Tx de Conv.',
    'Comissao_Parcela': 'Comissao',
    'Total do Repasse_Parcela': 'Repasse'
}, inplace=True)

## looping em cada data frame
for (empresa, periodo), grupo in df_agrupado_teste:

    ## definindo o nome do arquivo e diretorio
    nome_arquivo = f'{empresa}_{periodo}.csv'
    caminho_completo_resumo = os.path.join(caminho_relatorio_final_resumo, nome_arquivo)

    ## definindo as colunas de valores para somar
    colunas_soma = ['Total do Bilhete', 'Tx de Conv.', 'Comissao',
       'Multa', 'Repasse']

    ## agrupando por data projecao e somando os valores
    df_somado = grupo.groupby('Data de Vencimento')[colunas_soma].sum().reset_index()

    ## somando valores
    total_faturamento = df_somado['Total do Bilhete'].sum() + df_somado['Multa'].sum()
    total_taxa_conv = df_somado['Tx de Conv.'].sum()
    total_agrupado = total_faturamento + total_taxa_conv
    total_comissao = df_somado['Comissao'].sum()
    total_repasse = df_somado['Repasse'].sum()

    ## incluindo linhas
    df_instrucao = pd.DataFrame([
        {'Data de Vencimento': np.nan, 'Total do Bilhete': np.nan, 'Tx de Conv.': np.nan, 'Comissao': np.nan, 'Multa': np.nan, 'Repasse': np.nan},
        {'Data de Vencimento': 'Implantação do faturamento (213/135):', 'Total do Bilhete': np.nan, 'Tx de Conv.': np.nan, 'Comissao': np.nan, 'Multa': np.nan, 'Repasse': total_faturamento},
        {'Data de Vencimento': 'Implantação da taxa de conv. (213/205):', 'Total do Bilhete': np.nan, 'Tx de Conv.': np.nan, 'Comissao': np.nan, 'Multa': np.nan, 'Repasse': total_taxa_conv},
        {'Data de Vencimento': 'Agrupar os dois títulos em um único (911107)', 'Total do Bilhete': np.nan, 'Tx de Conv.': np.nan, 'Comissao': np.nan, 'Multa': np.nan, 'Repasse': total_agrupado},
        {'Data de Vencimento': 'Divisão: 01 parcela da comissão:', 'Total do Bilhete': np.nan, 'Tx de Conv.': np.nan, 'Comissao': np.nan, 'Multa': np.nan, 'Repasse': total_comissao},
        { 'Data de Vencimento': 'Divisão: Demais parcelas serão compostas pelos valores de repasses por mês:', 'Total do Bilhete': np.nan, 'Tx de Conv.': np.nan, 'Comissao': np.nan, 'Multa': np.nan, 'Repasse': total_repasse}
    ])

    df_somado = pd.concat([df_somado, df_instrucao])

    ## salvando os arquivos
    print(f'SISTEMA: Salvando o arquivo "{nome_arquivo}"')
    df_somado.to_csv(caminho_completo_resumo, sep=';', decimal=',', encoding='latin-1', index=False, float_format='%.2f')

## salvando os dataframes dos chargebacks

df_chargeback_agrupado = df_chargeback.groupby(df_chargeback['Data de Debito'].dt.to_period('M'))

for periodo, df in df_chargeback_agrupado:
    ano_mes = periodo.strftime('%Y_%m')
    nome_arquivo = f'Chargeback_{ano_mes}.csv'

    caminho_completo = os.path.join(caminho_relatorio_final_chargeback, nome_arquivo)
    
    try:
        df.to_csv(caminho_completo, sep=';', decimal=',', encoding='latin-1', index=False)
        print(f'SISTEMA: Relatório {nome_arquivo} salvo com sucesso!')
    except Exception as e:
        print(f'AVISO: Falha ao salvar o arquivo. Erro: {e}')

end_time = datetime.now()
print(print(f'[SISTEMA] - [Salvamento]: Fim do salvamento (Tempo: {end_time - time1}).'))
print(f'SISTEMA: Encerrando sistema Nexus! (Tempo total: {end_time - start_time})')
