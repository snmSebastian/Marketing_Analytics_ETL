"""
MAESTRO DE CLIENTES: Orquestador de Dimensiones y Clasificación Regional.
Actualiza el maestro de clientes con datos de Fill Rate y Sales.

Consolida clientes, asigna canales y tipos de distribución mediante referencias
y reglas por país, reemplaza registros por clave país-cliente y corrige nombres.

La referencia prioriza Datalake sobre la información compartida por los países.
La consolidación transaccional prioriza Fill Rate sobre Sales.

Las rutas se obtienen de MasterCustomersPaths. El resultado sobrescribe
el Excel del maestro; no se garantiza que todas las clasificaciones
queden completas.

 Nota: Este módulo es el que garantiza que en Power BI los clientes no 
aparezcan como "Sin Clasificar", dándole orden al reporte regional.

 Primero asigna info proveniente de datalake, si no asigna segun reglas establecidas.
"""

#---------------- LIBRERIAS -----------------------
#--------------------------------------------------
# Liberia
import pandas as pd
import numpy as np
# Permite buscar y recuperar una lista de nombres de archivos que coinciden con un patrón específico.
import glob
import os
import sys
import re
from Fill_Rate.Process_ETL.Process_Files import asign_country_code, read_files
from Sales.Process_ETL.Process_Files import read_files_parquets
from Master_Customers.Process_ETL.process_files import *


def main():
    """
    Consolida clientes, aplica clasificaciones y sobrescribe el maestro.

    Carga referencias y actualizaciones, prepara los datos de Fill Rate
    y Sales, reemplaza registros por clave país-cliente y corrige nombres.

    Returns:
        None: Escribe el Excel del maestro e imprime mensajes de avance.

    Notes:
        Las referencias se deduplican priorizando Datalake y los clientes
        transaccionales priorizando Fill Rate. Ante una excepción,
        imprime el error y termina con código 1.
    """
    print("=" * 55)
    print(">>>  INICIANDO PROCESO: MD CUSTOMERS UPDATE ETL >>>")
    print("=" * 55)
    #--------------------------------------------------
    #---------------- RUTAS ---------------------------
    try:
        from config_paths import MasterCustomersPaths
        country_code_file=MasterCustomersPaths.INPUT_PROCESSED_COUNTRY_CODES_FILE
        customers_shared=MasterCustomersPaths.INPUT_RAW_Customers_Shared_by_Country_FILE
        
        md_customers=MasterCustomersPaths.OUTPUT_FILE_PROCESSED_MASTER_CUSTOMERS_FILE
        
        notation_customers_file=MasterCustomersPaths.INPUT_RAW_NOTATION_NAMES_FILE
        customers_datalake=MasterCustomersPaths.INPUT_RAW_QUERY_CUSTOMERS_FILE


        fill_rate_update=MasterCustomersPaths.INPUT_RAW_UPDATE_FILL_RATE_DIR
        sales_update=MasterCustomersPaths.INPUT_RAW_UPDATE_SALES_DIR
        
        # --- LECTURA DE ARCHIVOS DE CONFIGURACIÓN ---
        df_customers_shared = pd.read_excel(customers_shared,sheet_name='Customers_Shared_by_Country', dtype=str, engine='openpyxl')
        print('read customers shared ')
        df_customers_clasifications = pd.read_excel(customers_shared,sheet_name='Clasifications', dtype=str, engine='openpyxl')
        print('read customers clasificario')
        df_country = pd.read_excel(country_code_file,
                                    sheet_name='Code Country Fillrate', dtype=str, engine='openpyxl')
        print('read country')
        df_notation_customers=pd.read_excel(notation_customers_file, dtype=str, engine='openpyxl')
        print('notation ')
        df_customers_datalake=pd.read_excel(customers_datalake, dtype=str, engine='openpyxl')
        print('customers datalake')
        df_master=pd.read_excel(md_customers, dtype=str, engine='openpyxl')
        print('read md')
        df_fill_rate=read_files(fill_rate_update)
        print('read fr')
        df_sales=read_files_parquets(sales_update)
        print('read sales')
        # Unifico la informacion de clientes provenientes de datalake e informacion compartida por los paises
        df_customers_datalake.rename(columns={'Customer Name':'Sold-To Customer Name'},inplace=True)        
        df_customers_shared.rename(columns={'Country': 'fk_Country',
                                            'fk_Customer_Code': 'fk_Sold-To Customer Code',
                                            'Name_Customer':'Sold-To Customer Name',
                                            'Sold-To Dist Channel Shared':'fk_Dist_Channel'},inplace=True)
        
        df_all_customers=pd.concat([df_customers_datalake,df_customers_shared], ignore_index=True).drop_duplicates(['fk_Sold-To Customer Code','fk_Country'], keep='first')
        print('df_all_customers')
        
        # --- LECTURA Y CONSOLIDACIÓN DE DATOS DE ACTUALIZACIÓN --
        # consolido los clientes de fill rate y sales
        lst_columns_fr=['Country Code', 'Destination Country','Sold-To Customer Code','Sold-To Customer']
        lst_columns_sls=['fk_Country', 'fk_Sold_To_Customer_Code', 'Customer Name']

        df_fill_rate=df_fill_rate[lst_columns_fr]
        df_sales=df_sales[lst_columns_sls]

        df_fill_rate=asign_country_code(df_fill_rate, df_country)
        print('assign country')
        df_fill_rate.rename(columns={'Sold-To Customer Code': 'fk_Sold-To Customer Code',
                                    'Sold-To Customer':'Sold-To Customer Name'},inplace=True)
        print('rename col fr')
        df_sales.rename(columns={'Customer Name': 'Sold-To Customer Name',
                                 
                                 'fk_Sold_To_Customer_Code':'fk_Sold-To Customer Code'},inplace=True)
        print('rename col sales')
        
        lst_colums_md_customers=['fk_Country', 'fk_Sold-To Customer Code', 'Sold-To Customer Name']
        print('lst_colums_md_customers')
        df_fill_rate=df_fill_rate[lst_colums_md_customers]
        print('ok fill rate')
        print(df_fill_rate.columns)
        df_sales=df_sales[lst_colums_md_customers]
        print('ok sales')
        print(df_sales.columns)

        df_consolidated=pd.concat([df_fill_rate, df_sales], ignore_index=True).drop_duplicates(['fk_Sold-To Customer Code','fk_Country'], keep='first')
        print('df_consolidated')




        # Asigno clasificacion a todos los clientes, primero busco en datalake, si no asigno por regla establecida
        df_consolidated=assing_clasification(df_consolidated, df_all_customers, df_customers_clasifications)
        print('complete_clasification')
        
        df_update=update_excel_file(df_master,
                                    df_consolidated,
                                    name='master_customers')
        
        print('update_excel_file')

        
        df_update=notation_name(df_update,df_notation_customers)
        print('notation_name')
        
        df_update.to_excel(md_customers, index=False)
        print("Proceso de actualización de clientes completado exitosamente.")
        pass 
    except Exception as e:
        print(f"Error en procesamiento de datos de MD Customers: {e}")
        sys.exit(1)
if __name__ == "__main__":
    main()