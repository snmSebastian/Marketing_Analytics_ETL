# Librerias
import gc
import os
import sys
from concurrent.futures import ProcessPoolExecutor
import numpy as np
import pandas as pd
from tqdm import tqdm
import datetime
from pathlib import Path
from concurrent.futures import ProcessPoolExecutor
# Biblioteca para ver barra de progreso en consola (Instalar con: pip install tqdm)

# La importación debe ser relativa al paquete actual.
from Sales.Process_ETL.Process_Files import  read_files_parquets


BRANDS_VALIDAS = ['DEWALT', 'BLACK+DECKER', 'STANLEY', 'IRWIN']
COLS_DIMENSIONES_CRUCE = [
    'Week', 'Country', 'Brand', 'SBU', 'Category',
    'Corded / Cordless', 'Power Connect', 'Dewalt XR',
    'Customer Name', 'Channel'
]


def _normalizar_texto(serie):
    return serie.fillna('').astype(str).str.upper().str.strip()

def _limpiar_brand(serie):
    s = _normalizar_texto(serie).str.replace(' ', '', regex=False)
    return s.replace({
        'BLACK&DECKER': 'BLACK+DECKER',
        'BLACKANDDECKER': 'BLACK+DECKER'
    })

# =======================================
# ---- SELL IN -----
# =======================================
def process_sell_in(paths_sell_in, df_products, df_customers):
    
    df_sell_in = read_files_parquets(paths_sell_in)
    if df_sell_in is None or df_sell_in.empty:
            return [pd.DataFrame(), pd.DataFrame(), pd.DataFrame()]
    
    df_sell_in = df_sell_in.drop(columns=['Week'])

    df_sell_in['fk_Date'] = pd.to_datetime(df_sell_in['fk_Date'], format="%m/%d/%Y")
    df_sell_in['Week'] =df_sell_in['fk_Date'].dt.strftime('%G%V').fillna('')

    
    cols_sell_in = ['Week', 'fk_Country', 'fk_SKU', 'fk_Sold_To_Customer_Code', 'NSV']
    df_sell_in = df_sell_in[cols_sell_in].copy()

    # 1. Filtrar semanas ANTES de hacer merges pesados
    df_sell_in['Week'] = _normalizar_texto(df_sell_in['Week'])
    week_numeric = pd.to_numeric(df_sell_in['Week'], errors='coerce').fillna(0)
    df_sell_in = df_sell_in[week_numeric >= 202401]
    del week_numeric
    gc.collect()

    # 2. Preparar maestros limpios (sin duplicados por llave) y filtrar marcas válidas antes del merge
    cols_prod = ['SKU', 'Brand', 'GPP SBU', 'GPP Category Description', 'Corded / Cordless', 'Dewalt XR', 'Power Connect']
    df_prod_clean = df_products[cols_prod].drop_duplicates(subset=['SKU']).copy()
    df_prod_clean['SKU'] = _normalizar_texto(df_prod_clean['SKU'])
    df_prod_clean['Brand'] = _limpiar_brand(df_prod_clean['Brand'])
    df_prod_clean = df_prod_clean[df_prod_clean['Brand'].isin(BRANDS_VALIDAS)]

    df_sell_in['fk_SKU'] = _normalizar_texto(df_sell_in['fk_SKU'])
    # Inner merge filtra automáticamente las marcas no válidas y reduce filas de inmediato
    df_sell_in = pd.merge(
        df_sell_in,
        df_prod_clean,
        left_on='fk_SKU',
        right_on='SKU',
        how='inner'
    )
    df_sell_in.drop(columns=['fk_SKU', 'SKU'], inplace=True)
    gc.collect()

    # 3. Merge con Clientes
    cols_cust = ['fk_Sold-To Customer Code', 'Sold-To Customer Name', 'fk_Dist_Type']
    df_cust_clean = df_customers[cols_cust].drop_duplicates(subset=['fk_Sold-To Customer Code']).copy()
    df_cust_clean['fk_Sold-To Customer Code'] = _normalizar_texto(df_cust_clean['fk_Sold-To Customer Code'])

    df_sell_in['fk_Sold_To_Customer_Code'] = _normalizar_texto(df_sell_in['fk_Sold_To_Customer_Code'])
    df_sell_in = pd.merge(
        df_sell_in,
        df_cust_clean,
        left_on='fk_Sold_To_Customer_Code',
        right_on='fk_Sold-To Customer Code',
        how='left'
    )
    df_sell_in.drop(columns=['fk_Sold_To_Customer_Code', 'fk_Sold-To Customer Code'], inplace=True)

    # 4. Renombrar y convertir ventas a float32 para ahorrar 50% de RAM numérica
    df_sell_in.rename(columns={
        'fk_Country': 'Country',
        'GPP SBU': 'SBU',
        'GPP Category Description': 'Category',
        'Sold-To Customer Name': 'Customer Name',
        'fk_Dist_Type': 'Channel'
    }, inplace=True)

    df_sell_in['NSV'] = pd.to_numeric(df_sell_in['NSV'], errors='coerce').fillna(0).astype('float32')

    # Normalizar dimensiones de cruce una sola vez
    for col in COLS_DIMENSIONES_CRUCE:
        df_sell_in[col] = _normalizar_texto(df_sell_in[col])

    # 5. PRE-AGREGACIÓN CRÍTICA: Colapsar millones de filas de SKU a las dimensiones de campaña
    df_sell_in = df_sell_in.groupby(COLS_DIMENSIONES_CRUCE, as_index=False, observed=True)['NSV'].sum()
    gc.collect()

    print(f"sell in : {df_sell_in['Brand'].unique()}")

    return [
        df_sell_in[df_sell_in['Week'].str.startswith('2024')].reset_index(drop=True),
        df_sell_in[df_sell_in['Week'].str.startswith('2025')].reset_index(drop=True),
        df_sell_in[df_sell_in['Week'].str.startswith('2026')].reset_index(drop=True),
    ]


# =======================================
# ---- SELL OUT -----
# =======================================
def process_sell_out(path_sell_out, df_products):
    df_sell_out = read_files_parquets(path_sell_out)
    if df_sell_out is None or df_sell_out.empty:
        return [pd.DataFrame(), pd.DataFrame(), pd.DataFrame()]

    cols_sell_out = ['Year-Week', 'Country', 'Brand', 'SKU', 'Retailer', 'canal_venta', 'Venta neta']
    df_sell_out = df_sell_out[cols_sell_out].copy()

    # 1. Filtrar semanas ANTES del merge
    df_sell_out['Week'] = _normalizar_texto(df_sell_out['Year-Week']).str.replace('-', '', regex=False)
    df_sell_out.drop(columns=['Year-Week'], inplace=True)

    week_numeric = pd.to_numeric(df_sell_out['Week'], errors='coerce').fillna(0)
    df_sell_out = df_sell_out[week_numeric >= 202401]
    del week_numeric
    gc.collect()

    df_sell_out.rename(columns={'Brand': 'Brand_x'}, inplace=True)
    df_sell_out['SKU'] = _normalizar_texto(df_sell_out['SKU'])

    # 2. Merge con Productos
    cols_prod = ['SKU', 'Brand', 'GPP SBU', 'GPP Category Description', 'Corded / Cordless', 'Dewalt XR', 'Power Connect']
    df_prod_clean = df_products[cols_prod].drop_duplicates(subset=['SKU']).copy()
    df_prod_clean['SKU'] = _normalizar_texto(df_prod_clean['SKU'])

    df_sell_out = pd.merge(
        df_sell_out,
        df_prod_clean,
        on='SKU',
        how='left'
    )
    df_sell_out.drop(columns=['SKU'], inplace=True)

    # Resolver Brand_x vs Brand
    brand_x_clean = _limpiar_brand(df_sell_out['Brand_x'])
    brand_prod_clean = _limpiar_brand(df_sell_out['Brand'])
    df_sell_out['Brand'] = np.where(brand_x_clean == 'OTHER', brand_prod_clean, brand_x_clean)
    df_sell_out.drop(columns=['Brand_x'], inplace=True)
    del brand_x_clean, brand_prod_clean

    # Filtrar marcas válidas
    df_sell_out = df_sell_out[df_sell_out['Brand'].isin(BRANDS_VALIDAS)]
    gc.collect()

    df_sell_out.rename(columns={
        'GPP SBU': 'SBU',
        'GPP Category Description': 'Category',
        'Retailer': 'Customer Name',
        'canal_venta': 'Channel',
        'Venta neta':'NSV'
    }, inplace=True)

    df_sell_out['NSV'] = pd.to_numeric(df_sell_out['NSV'], errors='coerce').fillna(0).astype('float32')

    for col in COLS_DIMENSIONES_CRUCE:
        df_sell_out[col] = _normalizar_texto(df_sell_out[col])

    # 3. PRE-AGREGACIÓN CRÍTICA
    df_sell_out = df_sell_out.groupby(COLS_DIMENSIONES_CRUCE, as_index=False, observed=True)['NSV'].sum()
    gc.collect()

    print(f"sell out: {df_sell_out['Brand'].unique()}")

    return [
        df_sell_out[df_sell_out['Week'].str.startswith('2024')].reset_index(drop=True),
        df_sell_out[df_sell_out['Week'].str.startswith('2025')].reset_index(drop=True),
        df_sell_out[df_sell_out['Week'].str.startswith('2026')].reset_index(drop=True),
    ]


def channel_customers(lst):
    for df in lst:
        if df.empty:
            continue

        cust_upper = df['Customer Name'].astype(str).str.upper()

        condiciones_clientes = [
            cust_upper.str.contains('EASY', na=False),
            cust_upper.str.contains('COPPEL', na=False),
            cust_upper.str.contains('LIVERPOOL', na=False)
        ]
        resultados_clientes = ['EASY', 'COPPEL', 'LIVERPOOL']
        df['Customer Name'] = np.select(condiciones_clientes, resultados_clientes, default=df['Customer Name'])

        # Como ya reemplazamos a 'EASY', 'COPPEL' o 'LIVERPOOL', basta con .isin() (mucho más rápido que .str.contains)
        es_modern = df['Customer Name'].isin(resultados_clientes)
        df['Channel'] = np.where(es_modern, 'MODERM CHANNEL', df['Channel'])

    return lst


def campaigns_by_year(input_path_campaigns):
    df_campaigns = pd.read_excel(input_path_campaigns, sheet_name='Campaigns', dtype=str, engine='openpyxl')
    
    cols_num = ['Alcance', 'Impresiones', 'Importe gastado (USD)']
    for col in cols_num:
        df_campaigns[col] = pd.to_numeric(df_campaigns[col], errors='coerce').fillna(0)

    df_campaigns['Date'] = pd.to_datetime(df_campaigns['Semana'].str[:10], errors='coerce')
    df_campaigns['Week'] = df_campaigns['Date'].dt.strftime('%G%V').fillna('')
    df_campaigns['Brand'] = _limpiar_brand(df_campaigns['Brand'])
    for col in COLS_DIMENSIONES_CRUCE:
            if col != 'Brand':
                df_campaigns[col] = _normalizar_texto(df_campaigns[col])
    print(f"campañas {df_campaigns['Brand'].unique()}")

    cols_group = [
        'Country', 'Semana', 'Week', 'Nombre de la campaña', 'Campaign Consolidated',
        'Brand', 'Type Campaign', 'SBU', 'Category', 'Corded / Cordless',
        'Power Connect', 'Dewalt XR', 'Customer Name', 'Channel'
    ]
    df_campaigns = df_campaigns.groupby(cols_group, as_index=False).agg({
        'Alcance': 'sum',
        'Impresiones': 'sum',
        'Importe gastado (USD)': 'sum'
    })

    return [
        df_campaigns[df_campaigns['Week'].str.startswith('2024')].reset_index(drop=True),
        df_campaigns[df_campaigns['Week'].str.startswith('2025')].reset_index(drop=True),
        df_campaigns[df_campaigns['Week'].str.startswith('2026')].reset_index(drop=True),
    ]


def select_columns(row):
    valores_invalidos = {'ALL', '', '-', 'NAN', 'NONE', 'NULL'}
    return [
        col for col in COLS_DIMENSIONES_CRUCE
        if str(row[col]).upper().strip() not in valores_invalidos
    ]



def get_sales_fast(row, sales_arrays, sales_values):
    """Calcula la suma de ventas filtrando directamente sobre arreglos NumPy ya normalizados."""
    lst_columns_filter = select_columns(row)
    
    # Si todos los filtros son 'ALL' o inválidos, retornar el total global
    if not lst_columns_filter:
        return float(sales_values.sum())

    mask = np.ones(len(sales_values), dtype=bool)

    for col in lst_columns_filter:
        valor_original = row[col]
        col_arr = sales_arrays[col]

        if col == 'SBU' and '-' in valor_original:
            lista_valores = [v.strip() for v in valor_original.split('-') if v.strip()]
            mask &= np.isin(col_arr, lista_valores)
        else:
            mask &= (col_arr == valor_original)

        # Cortocircuito: si ya no quedan coincidencias, detener el bucle de inmediato
        if not mask.any():
            return 0.0

    return float(sales_values[mask].sum())


def _parallel_worker(df_chunk, df_sales):
    """Prepara los arreglos NumPy una sola vez por bloque y aplica get_sales_fast."""
    sales_arrays = {col: df_sales[col].to_numpy() for col in COLS_DIMENSIONES_CRUCE}

    sales_values = df_sales['NSV'].to_numpy(dtype=np.float64)

    df_chunk = df_chunk.copy()
    df_chunk['Sell-In'] = df_chunk.apply(
        lambda row: get_sales_fast(row, sales_arrays, sales_values),
        axis=1
    )
    return df_chunk

def execute_sales(lst_campaigns, lst_sales):
    """
    Calcula las ventas (Sell-In o Sell-Out) para cada bloque anual de campañas
    utilizando arreglos NumPy y procesamiento paralelo cuando el volumen lo amerita.
    """
    all_years_results = []

    for campaign, sales in zip(lst_campaigns, lst_sales):
        # Validación de seguridad: si alguno de los DataFrames del año está vacío, saltar
        if campaign.empty or sales.empty:
            print("Saltando un bloque por falta de registros.")
            continue

        # Determinar núcleos: usar 1 núcleo si hay pocas filas evita el costo de levantar procesos hijos
        num_cores = min(4, os.cpu_count() or 1)
        if len(campaign) < 50:
            num_cores = 1

        print(f"Utilizando {num_cores} núcleos de procesamiento para {len(campaign)} campañas.")
        df_chunks = np.array_split(campaign, num_cores)

        results = []
        if num_cores == 1:
            results.append(_parallel_worker(df_chunks[0], sales))
        else:
            with ProcessPoolExecutor(max_workers=num_cores) as executor:
                futures = [executor.submit(_parallel_worker, chunk, sales) for chunk in df_chunks]
                for future in tqdm(futures, desc="Procesando registros"):
                    results.append(future.result())

        all_years_results.append(pd.concat(results, ignore_index=True))

    if all_years_results:
        return pd.concat(all_years_results, ignore_index=True)

    print("No se procesó ningún dato.")
    return pd.DataFrame()
def debug_get_sales(row, df_sales):
    filtros = select_columns(row)
    tmp = df_sales.copy()

    print("----- FILTROS ACTIVOS -----")
    for col in filtros:
        print(col, "=>", repr(row[col]))

    print(f"\nInicio: filas={len(tmp)}, NSV={tmp['NSV'].sum():,.2f}")

    for col in filtros:
        valor = row[col]

        print(f"\nColumna: {col}")
        print("Valor buscado:", repr(valor))
        print("Valores ejemplo en ventas:", tmp[col].dropna().unique()[:10])

        if col == 'SBU' and '-' in valor:
            lista_valores = [v.strip() for v in valor.split('-') if v.strip()]
            tmp = tmp[tmp[col].isin(lista_valores)]
            print(f"{col} IN {lista_valores} -> filas={len(tmp)}, NSV={tmp['NSV'].sum():,.2f}")
        else:
            tmp = tmp[tmp[col] == valor]
            print(f"{col} == {valor} -> filas={len(tmp)}, NSV={tmp['NSV'].sum():,.2f}")

    return tmp
def main():
    try:
        from config_paths import SalesPaths, MasterCustomersPaths, CampaignsPaths, DatamindPaths

        md_product_processed_file = SalesPaths.INPUT_PROCESSED_MASTER_PRODUCTS_FILE
        md_customers = MasterCustomersPaths.OUTPUT_FILE_PROCESSED_MASTER_CUSTOMERS_FILE

        input_path_campaigns = CampaignsPaths.INPUT_FILE_RAW_EXCEL_CAMPAIGNS
        output_path_campaigns = CampaignsPaths.OUTPUT_FILE_PROCESSED_EXCEL_CAMPAIGNS
        sales_historic_processed_dir = SalesPaths.OUTPUT_PROCESSED_PARQUETS_DIR
        path_sell_out=DatamindPaths.OUTPUT_PROCESSED_PARQUETS_DIR
        #path_sell_out = r'C:\Users\SSN0609\OneDrive - Stanley Black & Decker\LAG Analytics & Data Repository - Documents\Analytics_Workspace\Data\Processed-Dataflow\Datamind\2024-2026'

        # 1. Lectura de maestros
        df_product = pd.read_excel(md_product_processed_file, dtype=str, engine='openpyxl')
        df_customers = pd.read_excel(md_customers, dtype=str, engine='openpyxl')
        print('read listo')

        # 2. Procesamiento y pre-agregación de Sell-In y Sell-Out
        lst_df_sellin = process_sell_in(sales_historic_processed_dir, df_product, df_customers)
        lst_df_sellout = process_sell_out(path_sell_out, df_product)

        # Liberar maestros de la RAM inmediatamente después de los merges
        del df_product, df_customers
        gc.collect()

        # 3. Estandarización de clientes/canales y re-agregación en Sell-Out
        lst_df_sellout = channel_customers(lst_df_sellout)
        lst_df_sellout = [
            df.groupby(COLS_DIMENSIONES_CRUCE, as_index=False, observed=True)['NSV'].sum()
            if not df.empty else df
            for df in lst_df_sellout
        ]
        print('>>> Customers')
        # 4. Lectura y agrupación de campañas por año
        lst_df_campaigns = campaigns_by_year(input_path_campaigns)
        print('>>> Campañas por año')
        # 5. Cálculo de Sell-Out por campaña y liberación de memoria de Sell-Out
        df_campaigns_final_sellout = execute_sales(lst_df_campaigns, lst_df_sellout)
        df_campaigns_final_sellout.rename(columns={'Sell-In': 'Sell-Out'}, inplace=True)
        print('>>> sell out')
        # 6. Cálculo de Sell-In por campaña y liberación de memoria de Sell-In
        df_campaigns_final_sellin = execute_sales(lst_df_campaigns, lst_df_sellin)
        print('>>> sell in')
        #fila = lst_df_campaigns[1].iloc[0]
        #detalle = debug_get_sales(fila, lst_df_sellout[1])
        #print(detalle)
        del lst_df_sellin, lst_df_campaigns,lst_df_sellout
        gc.collect()

        # 7. Consolidación final mediante llave compuesta exacta (sin crear strings temporales)
        llaves_campana = [
            'Country', 'Semana', 'Week', 'Nombre de la campaña', 'Campaign Consolidated',
            'Brand', 'Type Campaign', 'SBU', 'Category', 'Corded / Cordless',
            'Power Connect', 'Dewalt XR', 'Customer Name', 'Channel'
        ]
        df_campaigns_final = pd.merge(
            df_campaigns_final_sellin,
            df_campaigns_final_sellout[llaves_campana + ['Sell-Out']],
            how='left',
            on=llaves_campana
        )
        print('>>> Merge')
        # 8. Exportar a Excel sin columna de índice innecesaria
        df_campaigns_final.to_excel(output_path_campaigns, index=False)
        print('exito')

    except Exception as e:
        print(f"Error en procesamiento de datos de Ventas: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()