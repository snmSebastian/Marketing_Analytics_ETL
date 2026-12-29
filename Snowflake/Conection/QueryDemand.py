"""
EXTRACCIÓN DE DEMANDA Y FORECAST
------------------------------
Extrae datos de Snowflake para el año actual y los dos siguientes,
limitados a los grupos de demanda incluidos en el SQL.

FLUJO DE TRABAJO:
1. Conecta con PROD_MARTS.DEMAND mediante SSO.
2. Consulta vW_BRZ_DEMAND_HISTORY_FORECAST_TOOLS por año y grupo de demanda.
3. Aplica clean_sku a la columna Global Material.
4. Guarda QueryDemand.parquet en la ruta configurada.

NOTAS:
El filtro utiliza FYR_ID y no restringe la extracción desde el mes actual.
Los grupos ausentes de DMD_GRP_KEY IN (...) quedan fuera del resultado.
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
    print(">>>  INICIANDO PROCESO: DEMAND DATA EXTRACTION >>>")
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
                  FORECAST_VALUE_GSV AS "FORECAST_VALUE_GSV",
                  CURRENT_STANDARD_COST
                                    
            FROM PROD_MARTS.DEMAND.vW_BRZ_DEMAND_HISTORY_FORECAST_TOOLS
      
      WHERE 
      FYR_ID >= YEAR(CURRENT_DATE()) 
      AND FYR_ID <=YEAR(CURRENT_DATE())+2
     
     AND DMD_GRP_KEY IN ('ARDIST','AREASY','ARECOMM','ARFZ','ARHYPER','ARINTERCO','AROTHER',
                        'ARSODIMAC','CHARDISTFZ','MRARAFIL','MRAROTH','MRUROTH','BRARDIST',
                        'BRATA','BRATASP','BRCON','BRCONSP','BRECO','BRECOSP','BRHC','BRHCSP',
                        'BRMDRSP','BRMRO','BRMROSP','BROTHER','BROTHSP','BRVAR','BRVARSP','BRB2CSP',
                        'MRCA','MRGC','MROTHER','MRPAN','MRCCFNL','CHECOMM','CHINTERCO','CHMDR',
                        'CHOTHER','CHSODIMAC','MRCHMDR','MRCHOTH','CHTRAD','CHIND','COECOMM',
                        'COMDR','COOTHER','COSODIMAC','MRCOAFIL','MRCOOTH','MRECOTH','BRECEXP',
                        'MRECFNL','BNDSAWSEG','MRMXOTH','MXFNL','MXHD','MXINTERCO','MXMDR',
                        'MXOD','MXOM','MXOTHER','MXTRAD','MXWM','BRINTERCO','MRPEMDR','MRPEOTH',
                        'PEIND','PEINTERCO','PEMDR','PEOTHER','PESODIMAC','BRMDR','CHARPUBFZ','BRARPUB','COFNL','PEECOMM')
        """
#WHERE FISCAL_PERIOD >= MONTH(CURRENT_DATE()) 
      
    df_queryDemand=query(conexion,sql)
    df_queryDemand=clean_sku(df_queryDemand,'Global Material')
    df_queryDemand.to_parquet(demand_update_raw_dir / 'QueryDemand.parquet', index=False)
    print(">>>  PROCESO FINALIZADO: DEMAND DATA EXTRACTION >>>")

if __name__ == "__main__":
    main()
    