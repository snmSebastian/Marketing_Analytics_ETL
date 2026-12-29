"""
EXTRACCIÓN DE DATOS EDAS
-----------------------
Extrae datos de ventas, productos y retailers desde Snowflake para las
combinaciones de parent_customer y country incluidas en el SQL.

FLUJO DE TRABAJO:
1. Conecta con PROD_MARTS.EDAS_POS mediante SSO.
2. Consulta VW_BRZ_EDAS_POS desde el inicio del mes anterior, sin límite superior.
3. Aplica clean_sku a la columna SKU.
4. Guarda los resultados en el archivo Parquet configurado.
5. Elimina sbd_fiscal_year y sbd_fiscal_month del DataFrame en memoria.

NOTAS:
El filtro temporal utiliza sbd_fiscal_week_end_date, no el mes fiscal.
El Parquet conserva sbd_fiscal_year y sbd_fiscal_month porque se exporta
antes de eliminar esas columnas.
La transformación de SKU depende de la función externa clean_sku.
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
    from config_paths import DatamindPaths

    edas_update_output_file = DatamindPaths.INPUT_RAW_EDAS_FILE
    
    print("-" * 55)
    print(">>> INICIANDO PROCESO: EDAS DATA EXTRACTION >>>")
    print("-" * 55)
    conexion=conectar_snowflake_sso(Database="PROD_MARTS",Schema="EDAS_POS")
    sql="""
        SELECT
            sbd_fiscal_week_end_date AS "Date",
            TO_VARCHAR(sbd_fiscal_year) || '-' || TO_VARCHAR(sbd_fiscal_month) AS "Year-Month",
            TO_VARCHAR(sbd_fiscal_year) ||  TO_VARCHAR(sbd_fiscal_week) AS "Year-Week",
            
            sbd_fiscal_year,
            sbd_fiscal_month,

            country AS "Country",
            parent_customer AS "Retailer",
            brand AS "Brand",

            customer_material AS "SKU",
            customer_material_description AS "Sku Description",
        
            sell_through_pos_bcrncy_amt_usd AS "Venta neta",
            sell_in_pos_bcrncy_amt_usd AS "Venta bruta",
            POS_QUANTITY AS "Unidades vendidas",
            sell_through_pos_value AS "Precio Publico Estimado",
            sbd_fiscal_year AS "year"
        FROM 
            PROD_MARTS.EDAS_POS.VW_BRZ_EDAS_POS
        WHERE 
             LOWER(parent_customer) || '-' || LOWER(country) IN (
                            'dyna & cia sa-colombia',
                            'amazon.com services inc-brazil',
                            'casa ferretera sa-colombia',
                            'meico-colombia',
                            'jen-colombia',
                            'sodimac-colombia',
                            'sabesa-costa rica',
                            'novex-guatemala',
                            'grupo arena-peru',
                            'gw yichang-peru',
                            'easy-colombia'
                            )
             AND DATE_TRUNC('MONTH', sbd_fiscal_week_end_date) >=  DATEADD('MONTH', -1, DATE_TRUNC('MONTH', CURRENT_DATE()))

        """

    #            sbd_fiscal_year = EXTRACT(YEAR FROM CURRENT_DATE())
#            AND sbd_fiscal_month = EXTRACT(MONTH FROM CURRENT_DATE())


    #             AND DATE_TRUNC('MONTH', sbd_fiscal_week_end_date) >=  DATEADD('MONTH', -1, DATE_TRUNC('MONTH', CURRENT_DATE()))

     #  AND sbd_fiscal_month = MONTH(ADD_MONTHS(CURRENT_DATE(), -1))
    
    df_queryEDAS=query(conexion,sql)
    df_queryEDAS=clean_sku(df_queryEDAS,'SKU')
    df_queryEDAS.to_parquet(edas_update_output_file,index=False)
    df_queryEDAS = df_queryEDAS.drop(columns=['sbd_fiscal_year', 'sbd_fiscal_month'], errors='ignore')

    print(">>> PROCESO FINALIZADO:  EDAS DATA EXTRACTION >>>")


if __name__ == "__main__":
    main()
    