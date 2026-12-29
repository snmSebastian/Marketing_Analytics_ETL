"""
EXTRACCIÓN DE FORECAST GLOBAL
----------------------------
Extrae datos de forecast de Snowflake para la región LAG, correspondientes
al año actual y al siguiente, y guarda el resultado en formato Parquet.

FLUJO DE TRABAJO:
1. Conecta con PROD_MARTS.DEMAND mediante SSO.
2. Consulta VW_BRZ_GLOBAL_FORECAST_SNAPSHOT con filtros de año y región.
3. Aplica clean_sku a la columna Global Material.
4. Guarda QueryDemandSnapshot.parquet en la ruta configurada.

NOTAS:
El SQL filtra por FYR_ID, no por el mes actual.
No aplica una lista de DMD_GRP_KEY.
La transformación de Global Material depende de la función externa clean_sku.

"""

import snowflake.connector

from .Conection import conectar_snowflake_sso, query
from Sales.Process_ETL.Process_Files import clean_sku
    
def main():
    """
    Orquesta el flujo de extracción de datos de Demanda.
    El proceso incluye:
     1) Conexión a Snowflake vía SSO.
     2) Ejecución de query con filtros de periodo fiscal actual.
     3) Carga de resultados en DataFrame.
    Returns: None: La función orquesta el proceso y no devuelve un valor.
    """
    from config_paths import DemandPaths
    demand_update_raw_dir = DemandPaths.INPUT_RAW_UPDATE_DIR
    print("-" * 55)
    print(">>>  INICIANDO PROCESO: DEMAND SNAPSHOT DATA EXTRACTION >>>")
    print("-" * 55)
    conexion=conectar_snowflake_sso(Database="PROD_MARTS",Schema="DEMAND")
    sql="""
         SELECT
               FISCAL_PERIOD as "Fiscal Period",
               FYR_ID as "Fiscal Year",
               PROD_KEY as "Global Material",
               DMD_GRP_KEY as "Demand Group",
               LOC_KEY as "Plant Code",
               GPP_BASIC_SBU_NAME as "SBU",
               GPP_BASIC_DIV_NAME as "GPP Division Code",
               DMD_GPP_CTGY_CD as "GPP Category Code",
               DMD_GPP_BASIC_PORTFOLIO as "GPP Portfolio Code",
               FCST_QTY,
               FORECAST_VALUE_GSV_USD AS "FORECAST_VALUE_GSV",
               FORECAST_VALUE_GSV AS "FORECAST_VALUE_GSV_LC",            
               CURRENT_STANDARD_COST,
               CRNCY_KEY,
                                 
         FROM PROD_MARTS.DEMAND.VW_BRZ_GLOBAL_FORECAST_SNAPSHOT
         WHERE 
         FYR_ID >= YEAR(CURRENT_DATE()) 
         AND FYR_ID <=YEAR(CURRENT_DATE())+1
      
      AND DMD_GRP_BUS_REGN ='LAG'

        """
#WHERE FISCAL_PERIOD >= MONTH(CURRENT_DATE()) 
      
    df_queryDemand=query(conexion,sql)
    
    df_queryDemand=clean_sku(df_queryDemand,'Global Material')
    df_queryDemand.to_parquet(demand_update_raw_dir / 'QueryDemandSnapshot.parquet', index=False)
    print(">>> PROCESO FINALIZADO: DEMAND SNAPSHOP DATA EXTRACTION >>>")

if __name__ == "__main__":
    main()
    