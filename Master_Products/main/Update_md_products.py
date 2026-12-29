"""
MAESTRO DE PRODUCTOS: El Gran Consolidador y Estandarizador Regional
-------------------------------------------------------------------
Este script representa la etapa final del pipeline de productos. Su misión es ejecutar 
el proceso de "Upsert" (Update + Insert) para integrar los SKUs validados desde los 
archivos de revisión (Workfiles) al Maestro de Productos oficial. 

Es el filtro de calidad final: asegura que cada registro tenga una marca normalizada, 
una jerarquía GPP correcta y las clasificaciones técnicas (HTS/PWT) completas antes 
de que la data llegue a los tableros de Power BI.

FLUJO DE TRABAJO:
1. Sincronización de Revisiones: Filtra y carga únicamente los SKUs marcados como 
   'Verified' u 'OK' en el archivo de revisión de nuevos productos.
2. Enriquecimiento Técnico: Cruza la data con los módulos de HTS y PWT para 
   inyectar metadatos de categorías específicas y proyectos NPI.
3. Normalización Marcaria: Utiliza un motor de mapeo inverso para estandarizar 
   variaciones de nombres de marca (ej: 'B+D' o 'DewaltPower' -> 'DEWALT').
4. Clasificación Jerárquica: Asigna Brand Groups y Category Groups de forma 
   vectorizada para garantizar coherencia en el reporte regional.
5. Persistencia Final: Consolida, ordena y sobrescribe el Maestro de Productos.

💡 NOTA DE SENIOR:
El diccionario `BRAND_STANDARD_MAP` es crítico. Cualquier variante nueva detectada en 
fuentes externas debe incluirse allí para evitar duplicidad de marcas en el modelo.
"""

# ---------------- LIBRERIAS -----------------------
# --------------------------------------------------
import pandas as pd
import numpy as np
import  sys
import traceback
from Master_Products.Process_ETL.column_processing import  *
from Sales.Process_ETL.Process_Files import clean_sku

def main():
    """	
    Orquesta el proceso completo de Carga (L) y Consolidación del Maestro de Productos.	
    El flujo incluye:
        1) Ejecución del Upsert de SKUs base.
        2) Incorporación de datos HTS y PWT validados.	
        3) Estandarización de la columna Brand.
        4) Look-up final de Brand Group y Category Group (vía GPP).	
        5) Exportación del Maestro de Productos finalizado.	
    Returns: None: La función orquesta el proceso y sobrescribe el archivo Maestro de Productos final.
    """
    print("=" * 55)
    print(">>>  INICIANDO PROCESO: MD PRODUCTS UPDATE ETL >>>")
    print("=" * 55)
    try:
        # --- 1. DEFINICIONES Y CONFIGURACIÓN ---
        COL_KEY = 'SKU'
        lst_colums_by_refresh = [ 'SKU Base', 'SKU Description', 'Brand', 'GPP', 'GPP SBU',
        'GPP SBU Description', 'SBU Type', 'GPP Division Code',
        'GPP Division Description', 'GPP Category Code',
        'GPP Category Description', 'GPP Portfolio Code',
        'GPP Portfolio Description', 'Corded / Cordless', 'Batteries Qty',
        'Voltaje', 'Bare']

        lst_colums_create=[
            # Info tomada del archivo de brand
            'Sub-Brand','Brand Group',
            #Columna creada
            'Brand + SBU',
            #Archivo de Carlos( no lo ha actualizado)
             'Group 1','Group 2',
            #Primero cruzo por GPP y lo vacio lo completo con Archivo Jorge
            'Category Group', 'Big Rock', 
            #NPI file Adrian
            'NPI Project','Dewalt McLaren',
            #Archivo Jorge 
            'Categoria HTS', 'Familia HTS', 'Sub Familia HTS', 'Clase HTS',
            'NPI Project HTS', 'Posicionamiento HTS', 'Project Name',
            #Archivo compartido con los sku
            'Dewalt XR','DW Ind/HvyInd','DeWalt P&P',
            'Power Connect', 'B+D Power Connect 20V',

            #st top  categories
            'ST Top Categories',

            'ST Grinders Attachment',

            'SKU Type','Seed Type','Link']
        
        lst_col_md_product = [COL_KEY] + lst_colums_by_refresh + lst_colums_create
        lst_col_gpp=['GPP', 'GPP SBU',
        'GPP SBU Description', 'SBU Type', 'GPP Division Code',
        'GPP Division Description', 'GPP Category Code',
        'GPP Category Description', 'GPP Portfolio Code',
        'GPP Portfolio Description']

        from config_paths import MasterProductsPaths
        path_md_product = MasterProductsPaths.OUTPUT_PROCESSED_MASTER_PRODUCTS_FILE
        path_sku_review = MasterProductsPaths.WORKFILE_NEW_PRODUCTS_REVIEW_FILE
        path_hts=MasterProductsPaths.WORKFILE_HTS_FILE
        path_pwt=MasterProductsPaths.WORKFILE_PWT_FILE
        path_brand_gpp=MasterProductsPaths.INPUT_PROCESSED_GPP_BRAND_FILE # Usamos una variable para el archivo
        path_proyects=MasterProductsPaths.INPUT_PROCESSED_PROYECTS_FILE
        path_name_npi=MasterProductsPaths.INPUT_PROCESSED_NPI_FILE
        # ---  LECTURA DE FUENTES ---
        df_hts = pd.read_excel(path_hts, dtype=str, engine='openpyxl')
        df_pwt = pd.read_excel(path_pwt, dtype=str, engine='openpyxl')
        df_brand = pd.read_excel(path_brand_gpp, sheet_name='Brand', dtype=str, engine='openpyxl')
        df_gpp = pd.read_excel(path_brand_gpp, sheet_name='GPP', dtype=str, engine='openpyxl',keep_default_na=False)
        df_proyects=pd.read_excel(path_proyects, dtype=str, engine='openpyxl',sheet_name='Proyects')
        df_dewaltXR=pd.read_excel(path_proyects, dtype=str, engine='openpyxl',sheet_name='DW_XR')
        df_dw_ind=pd.read_excel(path_proyects, dtype=str, engine='openpyxl',sheet_name='Dewalt Indust_Type')
        df_dw_pyp=pd.read_excel(path_proyects, dtype=str, engine='openpyxl',sheet_name='DeWalt P&P')    
        df_powerconnect=pd.read_excel(path_proyects, dtype=str, engine='openpyxl',sheet_name='PowerConnect')
        df_st_attachment=pd.read_excel(path_proyects, dtype=str, engine='openpyxl',sheet_name='Stanley Grinder Attachment')
        df_name_npi=pd.read_excel(path_name_npi,dtype=str,engine='openpyxl',sheet_name='Name Project')
        #-------------------------------
        #--- limpieza sku
        #------------------------------
        
        df_hts = clean_sku(df_hts, 'SKU').drop_duplicates(subset=['SKU'])
        df_pwt = clean_sku(df_pwt, 'SKU').drop_duplicates(subset=['SKU'])
        df_proyects = clean_sku(df_proyects, 'SKU').drop_duplicates(subset=['SKU'])
        df_dewaltXR = clean_sku(df_dewaltXR, 'SKU').drop_duplicates(subset=['SKU'])
        df_dw_ind = clean_sku(df_dw_ind, 'SKU').drop_duplicates(subset=['SKU'])
        df_dw_pyp = clean_sku(df_dw_pyp, 'SKU').drop_duplicates(subset=['SKU'])
        df_gpp = clean_sku(df_gpp, 'GPP').drop_duplicates(subset=['GPP'])
        df_name_npi=clean_sku(df_name_npi,'SKU').drop_duplicates(subset=['SKU'])

       
        # ---  PROCESO ETL CENTRAL ---
        
        # ================================
        # ACTUALIZACIÓN SKUs
        # ================================
            
        #  Actualizar/Agregar SKUs provenientes de SKU REVIEW (solo las columnas lst_colums_by_refresh)
        df_update_md = update_master_products(path_md_product, path_sku_review, lst_col_md_product, lst_colums_by_refresh)
        df_update_md = clean_sku(df_update_md, 'SKU')
        df_update_md=df_update_md.drop_duplicates(subset=['SKU'])
        print('update master products with SKU REVIEW')

        #asigno/actualizo big rock y category group, segun GPP 
        lst_col_bigrock_category=['Category Group','Big Rock']
        df_update_bigrock_cateoryGroup = update_master_data(df_update_md, df_gpp, 'GPP', lst_col_bigrock_category)


        #Asigno nombre de proyectos
        df_assign_proyects= assign_proyects(df_update_bigrock_cateoryGroup, df_proyects, df_dewaltXR, df_dw_ind,df_dw_pyp,df_powerconnect)
        #Asigno nombre de proyecto npi
        lst_col_npi=['NPI Project',	'Dewalt McLaren']
        df_assign_name_proyects_npi=update_master_data(df_assign_proyects,df_name_npi,'SKU',lst_col_npi)
        
        #------  Agregar info HTS 
        #completa los nulos en 'Big Rock', 'Top Category' con info de jorge
        lst_columns_hts=[ 'SKU Base', 'SKU Description', 'Brand','Big Rock', 'Category Group', 'Categoria HTS', 'Familia HTS',
                        'Sub Familia HTS', 'Clase HTS', 'NPI Project HTS', 'Posicionamiento HTS']
        df_update_hts = update_master_data(df_assign_name_proyects_npi, df_hts, COL_KEY, lst_columns_hts)
        print('update master hts')
        #print(df_update_hts[df_update_hts['SKU'] == 'STHT0-77363']['Posicionamiento HTS'])


        # ----  Agregar info PWT
        lst_columns_pwt=['Corded / Cordless','Batteries Qty', 'Dewalt XR','DW Ind/HvyInd','Group 1','Group 2']
        df_update_pwt = update_master_data(df_update_hts, df_pwt, COL_KEY, lst_columns_pwt)
        print('update master pwt') 

        #----- Agregar info ST TOP CATEGORIES
        df_st_top_categories=assing_st_top_categories(df_update_pwt)

        # ---- Completo info para GPP ='-'        
        df_st_top_categories['GPP']=df_st_top_categories['GPP'].fillna('N/A-N/A-N/A-N/A')
        df_final_update=update_master_data(df_st_top_categories,df_gpp,'GPP',[col for col in lst_col_gpp if col != 'GPP'])
        print('update master gpp')


        #---  TRATAMIENTO DE BRAND Y ASIGNACIÓN DE BRAND GROUP
        df_final_update=assing_brand(df_final_update,df_brand)

        #Asigno Seed Type
        df_final_update=assign_seed_type(df_final_update)
        print('seed type')

        print(df_final_update.columns)
        #asigno attachment stanley pwt y pta
        df_md_products_updated=assign_st_attachment(df_final_update,df_st_attachment)
        print('Attachment stanley')        
        #Selecciono y ordeno las columnas que finalmente compornen el md products

        df_md_products_updated =df_md_products_updated[lst_col_md_product]
        print('orden columnas')

        # Ordeno md products
        df_md_products_updated=df_md_products_updated.sort_values(by=['SKU','SKU Base','GPP','Brand','SKU Description'])
        print('sort')
        df_md_products_updated.drop_duplicates(subset=['SKU'], inplace=True)
        print('drop duplicate')

        # ---EXPORTACIÓN ---
        #ruta=r'C:\Users\SSN0609\OneDrive - Stanley Black & Decker\LAG Analytics & Data Repository - Documents\Analytics_Workspace\Data\Processed-Dataflow\Master_Products\prueba.xlsx'
        df_md_products_updated.to_excel(path_md_product, index=False)
        #df_md_products_updated.to_excel(ruta, index=False)
                
        print("Proceso de actualización de productos completado exitosamente.")
        pass
    except Exception as e:
        print(
            "Error en procesamiento de datos de Maestro de Productos: "
            f"{type(e).__name__}: {e}",
            file=sys.stderr,
        )
        traceback.print_exc()
        sys.exit(1)

if __name__ == "__main__":
    main()