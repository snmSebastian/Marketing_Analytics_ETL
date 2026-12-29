"""
EL CENTINELA DE POWER TOOLS: FILTRO DE CALIDAD PWT/FAS
-----------------------------------------------------
Este script es el filtro de seguridad para que el reporte de Power Tools no sea un caos. 
Su misión es encontrar SKUs de PWT y FAS (especialmente de DEWALT) que están "volando" 
sin una clasificación de 'Group 1' o 'Group 2' adecuada. 

Básicamente, le ahorra horas al analista diciéndole exactamente qué productos nuevos 
entraron al sistema o cuáles tienen datos incompletos que arruinarían las gráficas de ventas.

FLUJO DE TRABAJO:
1. Selección de Élite: Filtra el Maestro de Productos para quedarse solo con lo que 
   importa aquí: SBUs de Power Tools (PWT) o Fastening (FAS) bajo la marca DEWALT.
2. Cruce de Identidad: Compara contra el archivo de trabajo histórico para ver quién 
   es un "New SKU" y quién ya estaba en el radar.
3. Detector de Vacíos: Escanea las columnas 'Group 1' y 'Group 2'. Si encuentra el 
   famoso guion "-", levanta una bandera de "Revisión: Faltan datos".
4. Entrega de Tareas: Genera un Excel ordenado por prioridad para que el equipo de 
   Marketing solo rellene lo que falta.

💡 NOTA DE SENIOR:
¡Cuidado con los filtros! Este script tiene "hardcodeado" que solo mira DEWALT y 
ciertas SBUs. Si mañana el negocio pide incluir Stanley o Black+Decker en este 
flujo de PWT, vas a tener que ajustar la lógica en `update_file_pwt`. 
Además, recuerda que este archivo *sobrescribe* el workfile, así que asegúrate 
de que nadie lo tenga abierto o el script va a tronar por permisos de Excel.
"""
import pandas as pd
import numpy as np
import sys
from Sales.Process_ETL.Process_Files import clean_sku
from Master_Products.Process_ETL.column_processing  import assign_proyects,update_file_pwt,update_master_data

def main():
    """	
    Función principal que orquesta la generación del archivo de trabajo PWT.	
    Carga el Maestro de Productos y el archivo PWT de referencia. Llama a la función de validación	
    y sobrescribe el archivo de trabajo PWT con la lista de SKUs que necesitan verificación y los que ya están verificados.	
    
    Returns: None: La función orquesta el proceso y guarda el resultado en un archivo Excel (Workfile PWT).
    """
    print("=" * 55)
    print("--- 🔄 INICIANDO PROCESO: PWT UPDATE ETL ---")
    print("=" * 55)
    try:
        from config_paths import MasterProductsPaths
        path_md_product = MasterProductsPaths.OUTPUT_PROCESSED_MASTER_PRODUCTS_FILE
        path_pwt=MasterProductsPaths.WORKFILE_PWT_FILE
        path_proyects=MasterProductsPaths.INPUT_PROCESSED_PROYECTS_FILE

        lst_columns_pwt=['SKU', 'SKU Base', 'SKU Description', 'Brand', 'GPP SBU',
        'GPP Division Code', 'GPP Division Description',
        'GPP Category Description', 'GPP Portfolio Description','Corded / Cordless','Batteries Qty', 'Dewalt XR','DW Ind/HvyInd','Group 1','Group 2']
        df_pwt=pd.read_excel(path_pwt, dtype=str, engine='openpyxl')
        df_md_product=pd.read_excel(path_md_product, dtype=str, engine='openpyxl')
        df_proyects=pd.read_excel(path_proyects, dtype=str, engine='openpyxl',sheet_name='Proyects')
        df_dewaltXR=pd.read_excel(path_proyects, dtype=str, engine='openpyxl',sheet_name='DW_XR')
        df_dw_ind=pd.read_excel(path_proyects, dtype=str, engine='openpyxl',sheet_name='Dewalt Indust_Type')
        df_dw_pyp=pd.read_excel(path_proyects, dtype=str, engine='openpyxl',sheet_name='DeWalt P&P')    
        df_powerconnect=pd.read_excel(path_proyects, dtype=str, engine='openpyxl',sheet_name='PowerConnect')
        

        #------------------------
        #-- limpieza sku
        #---------------------
        df_pwt=clean_sku(df_pwt,'SKU')
        df_md_product=clean_sku(df_md_product,'SKU')



        # ----  Agregar info PWT
        # Primero agrego la informacion de pwt al md products, para asi cuando actualice hts, no se pierda ningun ajuste
        
        #Asigno nombre de proyectos
        df_assign_proyects= assign_proyects(df_md_product, df_proyects, df_dewaltXR, df_dw_ind,df_dw_pyp,df_powerconnect)
        
        lst_pwt=['Corded / Cordless','Batteries Qty', 'Dewalt XR','DW Ind/HvyInd','Group 1','Group 2']
        df_update_md = update_master_data(df_assign_proyects, df_pwt, 'SKU', lst_pwt)
        
        df_update_pwt=update_file_pwt(df_update_md,lst_columns_pwt,df_pwt)
        df_update_pwt.to_excel(path_pwt, index=False)
        print("Proceso de actualización de productos completado exitosamente.")
        pass
    except Exception as e:
        print(f'Error en procesamiento de datos de PWT: {e}')
        sys.exit(1)

if __name__ == "__main__":
    main()