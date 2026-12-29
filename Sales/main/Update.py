"""
EL ACTUALIZADOR DE VENTAS: MOTOR DE CARGA INCREMENTAL
---------------------------------------------------
Procesa archivos de actualización de ventas y escribe resultados por período.

Lee archivos Parquet y tablas de referencia definidas en config_paths.
Normaliza SKU, calcula métricas de ventas y NPI, clasifica clientes y
compara la cantidad de filas y las sumas de 'Total Sales' antes y después.

Escribe archivos 'sales_<período>.parquet' en el directorio de salida.
No combina registros con el histórico: los archivos de períodos coincidentes
pueden sobrescribirse. Las diferencias de control se imprimen, pero no
impiden la escritura. Utiliza el 'NSV' recibido, sin recalcularlo.

"""

# Librerias
import pandas as pd
import glob
import os
import sys
from pathlib import Path
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import gc
import traceback
from pathlib import Path
from zipfile import BadZipFile

# La importación debe ser relativa al paquete actual.
from Sales.Process_ETL.Process_Files import (read_files_parquets,group_parquet,format_columns,clean_sku,
                                             process_columns_sales,
                                             
                                             assign_nsv,assign_selling_unit_price,assign_NPI_New_Carryover,
                                             LaunchYear_VR,assign_num_batteries, assign_NSV_NPI_w_Combo,sodimac)







def main():
    """
    Procesa las actualizaciones de ventas y guarda archivos Parquet por período.

    Lee rutas desde config_paths, carga referencias y aplica limpieza,
    cálculos y clasificación. Compara filas y ventas antes de escribir.

    Returns:
        None: Escribe archivos e imprime mensajes de avance y control.

    Notes:
        No combina los datos con el histórico ni recalcula 'NSV'.
        Las diferencias detectadas no bloquean la escritura.
        Ante una excepción, imprime el error y termina con código 1.
    """
    print("=" * 55)
    print(">>>  INICIANDO PROCESO: SALES UPDATE ETL >>>")
    print("=" * 55)
    try:
        # --- CONFIGURACIÓN DE RUTAS ---
        from config_paths import SalesPaths,MasterCustomersPaths       
        sales_update_raw_dir = SalesPaths.INPUT_RAW_UPDATE_DIR
        country_code_file = SalesPaths.INPUT_PROCESSED_COUNTRY_CODES_FILE
        processed_gross_to_net=SalesPaths.INPUT_PROCESSED_GROSS_TO_NET_FILE
        npi=SalesPaths.INPUT_PROCESSED_NPI_FILE
        md_product_processed_file=SalesPaths.INPUT_PROCESSED_MASTER_PRODUCTS_FILE
        md_customers=MasterCustomersPaths.OUTPUT_FILE_PROCESSED_MASTER_CUSTOMERS_FILE
        #sales_historic_processed_dir =SalesPaths.OUTPUT_PROCESSED_PARQUETS_DIR_PRUEBA
        sales_historic_processed_dir =SalesPaths.OUTPUT_PROCESSED_PARQUETS_DIR

        #===============================
        # --- Lectura de archivos 
        #===============================
        df_update = read_files_parquets(sales_update_raw_dir,mostrar_progreso=False)
        df_country = pd.read_excel(country_code_file, sheet_name='Region', dtype=str, engine='openpyxl')
        df_md_product=pd.read_excel(md_product_processed_file,dtype=str, engine='openpyxl')
        df_gross_to_net=pd.read_excel(processed_gross_to_net,dtype=str, engine='openpyxl')
        # Asegurar que npi se lea correctamente según los nombres de las pestañas
        df_npi=pd.read_excel(npi,sheet_name='Database',dtype=str, engine='openpyxl')
        df_filter_npi=pd.read_excel(npi,sheet_name='NPI Concat', dtype=str, engine='openpyxl')
        df_customers=pd.read_excel(md_customers,dtype=str, engine='openpyxl')
        print('read listo')

        # Esta validación debe ocurrir antes de clean_sku y de calcular sumas.
        if df_update is None or df_update.empty:
            print("No hay archivos para actualizar. Finalizando proceso.")
            return


        print("read listo")
        #----------------------
        #----- LIMPIEZA SKU
        #----------------------
        df_update=clean_sku(df_update,'fk_SKU')
        df_md_product=clean_sku(df_md_product,'SKU')
        df_npi=clean_sku(df_npi,'SKU')
        df_filter_npi=clean_sku(df_filter_npi,'SKU')
        print('clean')
        # Elimina duplicados
        df_md_product.drop_duplicates(subset=['SKU'], keep='first', inplace=True)
        print('delete duplicados')
        len_init = len(df_update)
        suma_init=df_update["Total Sales"].astype(float).sum()

        #=========================================================
        # --- PROCESAMIENTO DE ARCHIVOS DE ACTUALIZACIÓN ---
        #=========================================================
        # Definir las columnas relevantes para el procesamiento. 

        lst_columns = ['Source System', 'Document Type','fk_Date','fk_year_month', 'Week','Region Consolidated','fk_Country','Country Detail',
                       'Sales Type', 'Sales Type Detail','Sales Type Invoince Country',
                       'fk_Sold_To_Customer_Code','Customer Name','fk_SKU',
                       'Total Sales', 'Total Cost', 'Units Sold','Units Return','NSV','FX Rate NSV','fx_nsv_financial','Outbound','GSV Local']

        if df_update is None or df_update.empty:
            print("No hay archivos para actualizar. Finalizando proceso.")
            return

        df_update = process_columns_sales(df_update, lst_columns)
        print( "process columns")
        #=========================================================
        #--- ASIGNACIÓN COLUMNAS CALCULADAS
        #=========================================================
        df_update=assign_selling_unit_price(df_update)
        print( "assing selling price")
        print(f'{df_update['Total Sales'].astype(float).sum()}')
        print(f'{len(df_update)}')
        df_update=assign_NPI_New_Carryover(df_update,df_npi,df_country)
        print(f'{len(df_update)}')
        print(f'{df_update['Total Sales'].astype(float).sum()}')

        print( "assing npi")
        df_update=LaunchYear_VR(df_update,df_npi,df_country)
        print( "assing launch year")
        print(f'{df_update['Total Sales'].astype(float).sum()}')
        print(f'{len(df_update)}')
        df_update=assign_num_batteries(df_update,df_md_product)
        print( "assing num batteries")
        print(f'{df_update['Total Sales'].astype(float).sum()}')
        print(f'{len(df_update)}')
        df_update=assign_NSV_NPI_w_Combo(df_update,df_filter_npi)
        print( "assing npi w combo")
        print(f'{df_update['Total Sales'].astype(float).sum()}')
        print(f'{len(df_update)}')

        df_update=sodimac(df_update,df_customers)
        print('sodimac')    
        print(f'{df_update['Total Sales'].astype(float).sum()}')
        print(f'{len(df_update)}')
    

        #====================================
        # --- Formato de columnas ---
        #====================================
        lst_columns_srt = ['Source System', 'Document Type','fk_Date','fk_year_month', 'Week','Region Consolidated','fk_Country','Country Detail',
                          'Sales Type', 'Sales Type Detail','Sales Type Invoince Country',
                          'fk_Sold_To_Customer_Code', 'Customer Name','fk_SKU',
                          'New New/Carryover',
                          'VR %','Launch Year','Sodimac']
        lst_columns_float = ['Total Sales', 'Total Cost', 'Units Sold','Units Return','NSV','FX Rate NSV',
                            'Selling Unit Price',
                            'NPI Incremental Sales $',
                            'Num Batteries Sales',
                            'Net Sales NPI w/Combo',
                            'fx_nsv_financial',
                            'Outbound','GSV Local']
        
        df_final=format_columns(df_update,lst_columns_srt,lst_columns_float)
        del df_update
        
        suma_end=df_final["Total Sales"].astype(float).sum()
        if len_init == len(df_final) and round(suma_init, 0) == round(suma_end, 0):
            print(f'{"*"*55}')
            print("La longitud del DataFrame procesado coincide con la del DataFrame original.")
            print(f'El dataframe original y final tienen la misma suma de ventas: {suma_init}')
            print(f'{"*"*55}')
        
        else:
            print(f'{"*"*55}')
            print(" ADVERTENCIA: Los totales o registros no coinciden.")
            print(f'longitud dataset inicial: {len_init}')
            print(f'longitud dataset procesado: {len(df_final)}')
            print(f'diferencia en registros: {len(df_final) - len_init}')
            
            diff_len = len(df_final) - len_init
            print(f'Porcentaje de diferencia (filas): {(diff_len / len_init) * 100:.2f}%' if len_init != 0 else "0%")

            print(f'la suma inicial es: {suma_init}')
            print(f'la suma final es: {suma_end}')
            print(f'la diferencia es: {suma_init-suma_end}')
            print(f'El porcentaje de diferencia es: {(suma_init-suma_end)/suma_init*100:.2f}%')
            print(f'{"*"*55}')



        # --- ESCRITURA DE LOS DATOS ACTUALIZADOS ---
        group_parquet(df_final, sales_historic_processed_dir,name='sales')
        print("Sales ETL Update completed successfully.")
        pass
    except Exception as e:
        print(f"Error en procesamiento de datos de Ventas: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()
