"""
EXTRACCIÓN DEL MAESTRO DE PRODUCTOS
---------------------------------
Extrae identificadores, descripciones, marcas, jerarquías GPP y fuentes
de energía desde DIM_FINAL_PRODUCT en Snowflake.

FLUJO DE TRABAJO:
1. Conecta con PROD_EDW.DIMENSIONS mediante SSO.
2. Consulta los atributos de producto sin filtros activos.
3. Aplica clean_sku a la columna SKU.
4. Guarda el resultado en el archivo Parquet configurado.

NOTAS:
SKU toma el primer valor no nulo entre prod_id_hrmz, prod_id_hrmz_key
y prod_id_hrmz_parent, en ese orden.
El filtro por FINAL_GPP_DESC_SYS está comentado y no limita la extracción.
La transformación de SKU depende de la función externa clean_sku.
"""

import snowflake.connector

from .Conection import conectar_snowflake_sso, query, conectar_snowflake_password
from Sales.Process_ETL.Process_Files import clean_sku
    
def main():
    """
    Extrae el maestro de productos y lo guarda en formato Parquet.

    Utiliza MasterProductsPaths.INPUT_RAW_SkuName_FILE como ruta de salida.
    Consulta DIM_FINAL_PRODUCT sin filtros, aplica clean_sku a SKU
    y exporta sin índice.

    No devuelve un valor. Imprime el inicio y el fin del proceso.
    No captura errores; el cierre de la conexión depende de query.
    """
    from config_paths import MasterProductsPaths
    SkuName_update_raw_dir = MasterProductsPaths.INPUT_RAW_SkuName_FILE
    print("-" * 55)
    print(">>>  INICIANDO PROCESO: MASTER PRODUCTS DATA EXTRACTION >>>")
    print("-" * 55)
    conexion=conectar_snowflake_sso(Database="PROD_EDW",Schema="DIMENSIONS")
    #conexion=conectar_snowflake_password(Database="PROD_EDW",Schema="DIMENSIONS")
    sql="""
              SELECT 
           coalesce(prod_id_hrmz,prod_id_hrmz_key,prod_id_hrmz_parent) as SKU,
            prod_desc_hrmz  AS "SKU Description",

            final_brand as "Brand",

            final_gpp AS "GPP Code",

            final_sbu_id AS "GPP SBU",
            final_sbu_desc AS "GPP SBU Description",

            final_gpp_division_id as "GPP Division Code",
            final_gpp_division_desc as "GPP Division Description",

            final_gpp_category_id as "GPP Category Code",
            final_gpp_category_desc as "GPP Category Description",

            final_gpp_portfolio_id as "GPP Portfolio Code",
            final_gpp_portfolio_desc as "GPP Portfolio Description",

            FINAL_POWER_SOURCE as "Corded / Cordless",

            FINAL_GPP_DESC_SYS as "System"

        FROM PROD_EDW.DIMENSIONS.DIM_FINAL_PRODUCT     
    """

   # WHERE FINAL_GPP_DESC_SYS IN ('SAPC11','SAPE03','QADAR','SAPBYD','QADCH','QADPE','QADBR')

    df_queryNameSku=query(conexion,sql)
    df_queryNameSku=clean_sku(df_queryNameSku,'SKU')
    df_queryNameSku.to_parquet(SkuName_update_raw_dir, index=False)
    #print(df_queryDemand.head())
    print(">>> PROCESO FINALIZADO: MASTER PRODUCTS DATA EXTRACTION >>>")


if __name__ == "__main__":
    main()
    