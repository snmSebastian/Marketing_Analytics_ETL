"""
Funciones de lectura, preparación y enriquecimiento de datos de ventas.

Permite consolidar archivos Parquet, normalizar columnas, construir claves de
cruce y calcular métricas mediante tablas de productos, países y referencias
de NPI y Gross-to-Net.

Las funciones reciben rutas o DataFrames y devuelven datos transformados,
modifican algunos objetos recibidos o escriben archivos Parquet agrupados
por 'fk_year_month'. Algunas funciones también imprimen mensajes de progreso,
advertencias o información de diagnóstico.

Este archivo define operaciones reutilizables; el código disponible no
incluye la secuencia que las ejecuta ni la carga de las tablas de referencia.

Los nombres y formatos de las columnas deben corresponder a los esperados
por cada función. Las normalizaciones y los valores usados cuando no hay
coincidencias varían entre operaciones.
"""

#====================================================
#---  LIBRERIAS
#====================================================
# Liberia
import pandas as pd
import numpy as np
# Permite buscar y recuperar una lista de nombres de archivos que coinciden con un patrón específico.
import glob
import os
import pyarrow as pa

import time


#====================================================
#---  LECTURA Y ESCRITURA DE ARCHIVOS PARQUET
#====================================================



def read_files_parquets(
    input_path,
    columns=None,
    *,
    mostrar_progreso=True,
):
    """
    Lee archivos Parquet con backend Arrow, consolida sus datos
    y convierte todas las columnas a texto respaldado por Arrow,
    en mayúsculas y sin espacios en los extremos.

    Parameters
    ----------
    input_path : str
        Directorio que contiene los archivos .parquet.
    columns : iterable[str] or None
        Columnas que se deben leer. None carga todas.
    mostrar_progreso : bool
        Muestra avance y duración por columna.

    Returns
    -------
    pd.DataFrame or None
        Resultado consolidado, o None si ninguna lectura tiene éxito.

    Notes
    -----
    Requiere pandas >= 2.0 y una versión compatible de PyArrow.
    Conserva valores ausentes como ausentes.
    Los errores ordinarios de lectura omiten el archivo.
    Un MemoryError detiene la ejecución.
    """
    if int(pd.__version__.split(".", 1)[0]) < 2:
        raise RuntimeError(
            "Esta función requiere pandas >= 2.0."
        )

    if columns is not None:
        if isinstance(columns, str):
            raise TypeError(
                "columns debe ser una colección de nombres, no un texto."
            )

        columns = list(columns)

        if not all(isinstance(col, str) for col in columns):
            raise TypeError(
                "Todos los elementos de columns deben ser cadenas."
            )

        if len(columns) != len(set(columns)):
            raise ValueError(
                "columns contiene nombres duplicados."
            )

    dtype_texto = pd.StringDtype(storage="pyarrow")

    files = glob.glob(
        os.path.join(input_path, "*.parquet")
    )

    if not files:
        print(
            f"Advertencia: No se encontraron archivos .parquet "
            f"en '{input_path}'.",
            flush=True,
        )
        return None

    frames = []
    fallidos = 0

    for numero, filename in enumerate(files, start=1):
        nombre = os.path.basename(filename)

        if mostrar_progreso:
            print(
                f"Leyendo {numero}/{len(files)}: {nombre}",
                flush=True,
            )

        try:
            frame = pd.read_parquet(
                filename,
                engine="pyarrow",
                columns=columns,
                dtype_backend="pyarrow",
            )

        except MemoryError:
            raise

        except PermissionError:
            fallidos += 1
            print(
                f"[ERROR] Permiso denegado: {nombre}.",
                flush=True,
            )
            continue

        except Exception as error:
            fallidos += 1
            print(
                f"[ERROR] No se pudo leer {nombre}: "
                f"{type(error).__name__}: {error}",
                flush=True,
            )
            continue

        frames.append(frame)

        # Elimina el alias local; frames conserva los datos.
        del frame

    del files

    if not frames:
        print(
            "Advertencia: Ningún archivo se pudo leer correctamente.",
            flush=True,
        )
        return None

    if fallidos:
        print(
            f"Advertencia: Se omitieron {fallidos} archivo(s). "
            "El resultado será parcial.",
            flush=True,
        )

    if mostrar_progreso:
        print(
            f"Consolidando {len(frames)} archivo(s)...",
            flush=True,
        )

    if len(frames) == 1:
        result = frames.pop()
        result.index = pd.RangeIndex(len(result))
    else:
        result = pd.concat(
            frames,
            axis=0,
            ignore_index=True,
            sort=False,
        )

    # Retira referencias a los DataFrames de entrada.
    del frames

    total_columnas = len(result.columns)

    for numero, col in enumerate(result.columns, start=1):
        if mostrar_progreso:
            print(
                f"Normalizando {numero}/{total_columnas}: {col!r}",
                flush=True,
            )

        inicio = time.perf_counter()

        result[col] = (
            result[col]
            .astype(dtype_texto)
            .str.upper()
            .str.strip()
        )

        if mostrar_progreso:
            print(
                f"Completada {col!r}: "
                f"{time.perf_counter() - inicio:.2f} s",
                flush=True,
            )

    return result


def group_parquet(df_processed, output_path, name=str):
    """ Guarda un dataframe consolidado en archivos Parquet segmentados por año-mes.
    Args:
        df_processed (pd.DataFrame): DataFrame ya limpio y procesado. Debe contener la columna 'fk_year_month'.
        output_path (str): Ruta del directorio donde se guardarán los archivos Parquet particionados.
        name (str, optional): Prefijo para los nombres de los archivos Parquet generados. Por defecto es 'fill_rate'. 

    Returns:
        None: La función no devuelve un valor, sino que guarda los archivos en el disco.
    """
    # 1. Asegurar que la carpeta destino existe (evita errores de I/O)
    os.makedirs(output_path, exist_ok=True)

    # 2. Agrupamos
    # Se crea un mapeo de indices donde
        # llave: fk_year_month
        #valor: indice de filas que poseen dicha llave
        
    groups = df_processed.groupby('fk_year_month', sort=False)

    for period, group in groups:
        # Construcción eficiente de la ruta
        filename = f"{name}_{period}.parquet"
        full_path = os.path.join(output_path, filename)
        
        # 3. Guardar: Usamos el engine 'pyarrow' explícitamente (es el más rápido)
        # y desactivamos el índice para ahorrar espacio y tiempo de cómputo.
        group.to_parquet(
            full_path, 
            index=False, 
            engine='pyarrow', 
            compression='snappy' # Equilibrio perfecto entre peso y velocidad
        )

#====================================================
#---  LIMPIEZA Y ESTANDARIZACIÓN DE DATOS
#====================================================
def clean_sku(df,name_column:str):
    """
    Limpia y estandariza la columna del argumento de entrada eliminando caracteres no deseados.
    Solo permite: Letras (A-Z), Números (0-9), y los caracteres /, \, ., -
    """
    
    # El patrón define una "lista blanca":
    # ^ dentro de [] significa "todo lo que NO sea lo siguiente"
    # A-Z0-9: Letras y números
    # /: Barra inclinada
    # \\: Barra invertida (se usan dos para escapar el carácter en Python)
    # \.: Punto (se escapa porque en regex el punto significa "cualquier carácter")
    # \-: Guion (se pone al final para evitar que defina un rango)
    allowed_pattern = r'[^A-Z0-9/\\.\-]'
    df[name_column] = df[name_column].fillna('').astype(str)
    df[name_column] = (
        df[name_column]
        .astype(str)          # Convierte a texto para evitar errores con nulos o números
        .str.upper()          # Convierte todo a mayúsculas
        # El replace elimina espacios y caracteres especiales en un solo paso:
        #.str.replace(allowed_pattern, '', regex=True)
        .str.replace('#',' ',regex=False)
        .str.strip()

    )
    return df

def format_columns(df: pd.DataFrame, lst_columns_str: list, lst_columns_float: list) -> pd.DataFrame:
    """
    Convierte las columnas especificadas a str o float, manejando errores de conversión:
    - Los errores en float se convierten a NaN y luego a 0.
    - Los valores NaN/nulos/errores en str se convierten a la cadena vacía "".
    """
    df=df[lst_columns_str+lst_columns_float].copy()
    #  CONVERSIÓN Y LIMPIEZA DE CADENAS (STR)
    for col in lst_columns_str:
        df[col] = (
            df[col]
            .astype(str)
            .str.lower()
            .str.replace("nan", "", regex=False)
            .str.strip()
            .fillna("")
        )
        
   

    #  CONVERSIÓN A FLOTANTE (FLOAT) con manejo de errores
    for col in lst_columns_float:
        df[col] = (
            pd.to_numeric(df[col], errors="coerce")
            .fillna(0)
            .astype(np.float32)
        )
        
    return df

#====================================================
#--- PREPARACIÓN DE VENTAS Y CLAVES DE CRUCE
#====================================================

def process_columns_sales(df_consolidated,lst_columns):
    """    
        Renombra, calcula columnas clave ('fk_year_month', 'clasification', 'fk_date_country_customer_clasification',
        'fk_Date'), y selecciona el subconjunto final de columnas para el DataFrame procesado.
    Args:
        df_consolidated (pd.DataFrame): DataFrame consolidado que contiene todas las columnas sin procesar.
        lst_columns (list): Lista de strings con los nombres de las columnas finales deseadas, incluyendo las recién creadas (e.g., 'fk_Date', 'fk_Country').
    Returns:
        pd.DataFrame: DataFrame final, filtrado por lst_columns, listo para ser guardado.
    """
    try:

        
        
        df_consolidated['clasification']=(df_consolidated['GPP Division'] + '-' +
                                         df_consolidated['GPP Category'] + '-' +
                                         df_consolidated['GPP Portafolio'])
        
        
        df_consolidated['fk_date_country_customer_clasification'] = (df_consolidated['fk_year_month'] + '-' +
                                                            df_consolidated['fk_Country']+ '-' +
                                                            df_consolidated['fk_Sold_To_Customer_Code']+ '-' +
                                                            df_consolidated['clasification']).str.upper().str.strip()
        
        
        
        df_processed = df_consolidated[lst_columns].copy()                                                                                                                                                                           
        # Convertir todas las columnas a mayúsculas y eliminar espacios
        for col in df_processed.columns:        
            df_processed.loc[:,col] = df_consolidated[col].astype(str).str.upper().str.strip()    
       
    except KeyError as e:
                print(f"Error: La columna {e} no se encontró en los archivos. ")
    return df_processed

def assing_region(df_country,df_processed):
    """
    Realiza un mapeo optimizado de Región mediante un diccionario de búsqueda (Hash Map).
    Normaliza strings para asegurar consistencia y evitar duplicados en el cruce.
    """

    # Preparación de la tabla maestra (df_country)
    # Limpieza proactiva: evitamos problemas de mayúsculas/espacios antes de crear el índice
    df_country = df_country.copy()
    df_country['Country'] = df_country['Country'].astype(str).str.upper().str.strip()
    df_country['Region'] = df_country['Region'].astype(str).str.upper().str.strip()
    
    # Eliminamos duplicados directamente sobre 'Country' para asegurar un mapeo 1:1
    mapping_dict = df_country.drop_duplicates('Country').set_index('Country')['Region'].to_dict()

    # Mapeo de Región
    # Normalizamos la columna de búsqueda en el DF principal
    df_processed['fk_Country'] = df_processed['fk_Country'].astype(str).str.upper().str.strip()
    df_processed['Region'] = df_processed['fk_Country'].map(mapping_dict)
    return df_processed

#====================================================
#---CÁLCULO DE MÉTRICAS DE VENTAS
#====================================================
def assign_nsv(df_processed, df_md_product, df_gross_to_net,df_country):
    """
    Asigna la Venta Neta (NSV) al DataFrame principal (Sales/Demand) mediante dos cruces Left Join:
    1. Cruce con el Maestro de Productos para obtener Brand y GPP SBU.
    2. Cruce con el factor Gross-to-Net (G2N%) usando una clave compuesta de fecha/categoría.
    
    Args:
        df_processed (pd.DataFrame): DataFrame principal (ej. Sales) con la columna 'fk_SKU'.
        df_md_product (pd.DataFrame): Maestro de Productos con datos de clasificación (Brand, SBU).
        df_gross_to_net (pd.DataFrame): Tabla de referencia con el porcentaje G2N.
    
    Returns:
        pd.DataFrame: DataFrame original con la nueva columna 'NSV' calculada.
    """
    #  Estandarización y Renombre (Master Data)
    df_md_product=df_md_product.copy()
    df_md_product.rename(columns={'SKU':'SKU_x', 'Brand':'Brand_x', 'GPP SBU':'GPP SBU_x'}, inplace=True)
    df_md_product['SKU_x'] = df_md_product['SKU_x'].astype(str).str.upper().str.strip()
    df_md_product.drop_duplicates(subset=['SKU_x'], inplace=True)
    # Aplicar estandarización a la clave de cruce del DataFrame principal
    df_processed['fk_SKU'] = df_processed['fk_SKU'].astype(str).str.upper().str.strip()

    # --- CRUCE 1: Obtener Brand y SBU del Master Product ---
    df_processed = pd.merge(
        df_processed,
        df_md_product[['SKU_x', 'Brand_x', 'GPP SBU_x']],
        how='left',
        left_on='fk_SKU',
        right_on='SKU_x',
    )
   
    df_processed=assing_region(df_country,df_processed)
   
    # Crear clave de cruce en el DataFrame principal
    df_processed['fk_g2n'] = (df_processed['fk_Date'].astype(str) + 
                             df_processed['Region'].str[:3] + 
                             df_processed['Brand_x'] + 
                             df_processed['GPP SBU_x'])
    # Renombrar columnas del G2N y aplicar inplace
    df_gross_to_net.rename(columns={'Date':'Date_y', 'Country':'Country_y', 'Brand':'Brand_y', 'SBU':'SBU_y'}, inplace=True)

    # Crear clave de cruce en el DataFrame Gross To Net
    df_gross_to_net['fk_g2n_y'] = (df_gross_to_net['Date_y'].astype(str) + 
                                   df_gross_to_net['Country_y'] + 
                                   df_gross_to_net['Brand_y'] + 
                                   df_gross_to_net['SBU_y'])
    df_gross_to_net.drop_duplicates(subset=['fk_g2n_y'], inplace=True)
    
    df_processed['fk_g2n'] = df_processed['fk_g2n'].str.upper().str.strip()
    df_gross_to_net['fk_g2n_y'] = df_gross_to_net['fk_g2n_y'].str.upper().str.strip()
    
    # --- CRUCE 3: Obtener el G2N% ---
    df_processed = pd.merge(
        df_processed,
        df_gross_to_net[['fk_g2n_y', 'G2N%']], # Seleccionar fk_g2n_y como clave
        how='left',
        left_on='fk_g2n',
        right_on='fk_g2n_y',
    )
  
    df_processed['Total Sales'] = pd.to_numeric(df_processed['Total Sales'], errors='coerce').fillna(0)
    df_processed['G2N%'] = df_processed['G2N%'].fillna(0)
    df_processed['G2N%'] = df_processed['G2N%'].astype(float)
    df_processed['NSV'] = df_processed['Total Sales'] * (1 - df_processed['G2N%'])
    
    # 3. Limpieza y Retorno
    cols_to_drop = ['SKU_x','Brand_x', 'GPP SBU_x',
                    'Country','Region',
                    'Date_y', 'Country_y', 'Brand_y', 'SBU_y', 'fk_g2n_y', 'fk_g2n','G2N%']
    df_processed.drop(columns=[col for col in cols_to_drop if col in df_processed.columns], inplace=True)
    
    return df_processed

def assign_selling_unit_price(df_processed):
    """
    Calcula el Precio Unitario de Venta ('Selling Unit Price') para cada transacción.
    
    Asegura que los campos de cálculo ('Total Sales' y 'Units Sold') sean numéricos,
    sustituye nulos (NaN) por cero y utiliza np.where para evitar errores de 
    división por cero.

    Args:
        df_processed (pd.DataFrame): DataFrame principal (ej. Sales) que contiene
                                     las columnas 'Total Sales' y 'Units Sold'.

    Returns:
        pd.DataFrame: El DataFrame modificado con la nueva columna 
                      'Selling Unit Price'.
    """
    # --- Aseguramos el tipo de dato y completamos los nulos con 0
    df_processed['Total Sales'] = pd.to_numeric(df_processed['Total Sales'], errors='coerce').fillna(0)
    df_processed['Units Sold'] = pd.to_numeric(df_processed['Units Sold'], errors='coerce').fillna(0).astype(int)
    
    df_processed['Selling Unit Price'] = np.where(
        # Condición: Si Units Sold es mayor que 0
        df_processed['Units Sold'] > 0,     
        # Valor si es True: La división
        df_processed['Total Sales'] / df_processed['Units Sold'],
        # Valor si es False: 0
        0.0
    )
    
    return df_processed
    
def assign_NPI_New_Carryover(df_processed,df_npi,df_country):
    """
    Asigna las clasificaciones de Nuevos Productos (NPI) e información incremental.
    
    El cruce se realiza en base a una clave compuesta (año-mes, país, SKU), 
    y posteriormente calcula las ventas incrementales de NPI.

    Args:
        df_processed (pd.DataFrame): DataFrame principal (ej. Sales) con las claves 
                                     'fk_year_month', 'fk_Country', 'fk_SKU' y 'NSV'.
        df_npi (pd.DataFrame): Tabla de referencia de Nuevos Productos (NPI) 
                               que contiene 'fk_YearMonthCountrySku' y 'Incremental %'.

    Returns:
        pd.DataFrame: El DataFrame modificado con las columnas 'New New/Carryover', 
                      'Incremental %', y 'NPI Incremental Sales $'.
    """



    df_processed=assing_region(df_country,df_processed)
    # 1. Obtener un nuevo DataFrame con las combinaciones únicas
    combinaciones_unicas = df_processed[['Region', 'fk_Country']].drop_duplicates()


    # 2. Si necesitas mantenerlo estrictamente como un conjunto (set) de tuplas:
    country = set(map(tuple, combinaciones_unicas.values))
    print(country)





    # llave para cruzar ventas con npi
    df_processed['fk_NPI'] = (df_processed['fk_year_month'].astype(str) + '-'+
                             df_processed['Region'] + '-'+
                             df_processed['fk_SKU'])
    
    #clave para cruzar sales con npi
    df_processed['fk_NPI']=df_processed['fk_NPI'].str.upper().str.strip()

    # Convertimos el array de únicos a un DataFrame de una columna y exportamos
    #pd.Series(df_processed['fk_NPI'].unique(), name='fk_NPI').to_excel(r'C:\Users\SSN0609\OneDrive - Stanley Black & Decker\Sebastian\fk_npi_unicos.xlsx', index=False)

    

    df_npi=df_npi.copy()
    df_npi['fk_YearMonthCountrySku']=df_npi['fk_YearMonthCountrySku'].str.upper().str.strip()
    df_npi.drop_duplicates(subset=['fk_YearMonthCountrySku'], inplace=True)
    #cruce para obtener New New/Carryover y Incremental %
    df_processed=pd.merge(
        df_processed,
        df_npi[['fk_YearMonthCountrySku','New New/Carryover','Incremental %']],
        how='left',
        left_on='fk_NPI',
        right_on='fk_YearMonthCountrySku',
    )


    df_processed['New New/Carryover']=df_processed['New New/Carryover'].fillna('Core')
    df_processed['NSV']=pd.to_numeric(df_processed['NSV'], errors='coerce').fillna(0).astype('float32')
    df_processed['Incremental %']=pd.to_numeric(df_processed['Incremental %'], errors='coerce').fillna(0).astype('float32')
    df_processed['NPI Incremental Sales $']=df_processed['NSV']*df_processed['Incremental %']
    cols_to_drop = ['fk_YearMonthRegionySku','Incremental %','fk_NPI','Country','Region']
   
    df_processed.drop(columns=[col for col in cols_to_drop if col in df_processed.columns], inplace=True)
    
    return df_processed

def LaunchYear_VR(df_processed,df_npi,df_country):
    """
    Asigna clasificación de 'Launch Year' y 'VR %' al DataFrame principal mediante cruces Left Join:
    1. Cruce con Country para obtener la Región.
    2. Cruce con Maestro NPI usando llave compuesta (Año-Región-SKU) para coincidencia estricta.
    
    Args:
        df_processed (pd.DataFrame): DataFrame principal con 'fk_year_month', 'fk_Country', 'fk_SKU'.
        df_npi (pd.DataFrame): Maestro de NPI filtrado por 'New New'.
        df_country (pd.DataFrame): Maestro de Países.
    
    Returns:
        pd.DataFrame: DataFrame original con columnas 'VR %' y 'Launch Year'.
    """
    # ======== TRATAMIENTO NPI ==========================================
    # año des, para determinar el rango de NPI
    start_year = 2021
    valid_years = list(range(start_year, start_year + 7)) # [2021, ..., 2027]
    #filtra npi para obtener solo los nuevos productos de los ultimos 3 años
    mask_npi = (
        (df_npi['New New/Carryover'] == 'New New') & 
        (df_npi['Fiscal Year'].astype(int).isin(valid_years)) 
    )
    df_npi_new = df_npi[mask_npi].copy()
    df_npi_new.rename(columns={'Fiscal Year':'Launch Year'}, inplace=True)
    df_npi_new=df_npi_new[['Launch Year','Region','SKU']].copy()
    df_npi_new['Region']=df_npi_new['Region'].str.upper().str.strip()
    df_npi_new['SKU']=df_npi_new['SKU'].str.upper().str.strip()

    #Ordenar y mantener solo el año de lanzamiento más antiguo para cada Region-SKU único
    df_npi_new.sort_values(by='Launch Year', ascending=False, inplace=True)
    df_npi_new.drop_duplicates(subset=['Region','SKU'],keep='first', inplace=True)


    #llaves para cruzar ventas con npi
    df_npi_new['fk_RegionSku']=(df_npi_new['Region']+'-'+
                                df_npi_new['SKU'])
    df_npi_new['fk_RegionSku']=df_npi_new['fk_RegionSku'].str.upper().str.strip()
    serie_new_map=df_npi_new.set_index('fk_RegionSku')['Launch Year']

    #============ TRATAMIENTO SALES =============================

    #===ASIGNACION DE REGION DE VENTA
   
    df_processed=assing_region(df_country,df_processed)
    # fk para saber si es un nuevo producto en algunos de los 3 años de interes
    df_processed['fk_RegionSku']=(df_processed['Region']+'-'+
                                  df_processed['fk_SKU'])
    
    #========== MAPEO DE LAUNC YEAR by RegionSku ================
    df_processed['npi_year'] = df_processed['fk_RegionSku'].map(serie_new_map)
    df_processed['npi_year'] = pd.to_numeric(df_processed['npi_year'], errors='coerce').astype('Int64')
    df_processed['sale_year'] = pd.to_numeric(df_processed['fk_year_month'].astype(str).str[:4], errors='coerce').astype('Int64')

    diferencia_años = df_processed['sale_year'] - df_processed['npi_year']
    condicion_es_npi = diferencia_años.notna() & diferencia_años.between(0, 2)
    valor_npi_str = 'npi' + df_processed['npi_year'].fillna(0).astype(int).astype(str)

    df_processed['Launch Year'] = np.select(
        [condicion_es_npi],
        [valor_npi_str],
        default="core"
    )

    df_processed['VR %']=np.where(
        df_processed['Launch Year'].str.lower().str.contains('npi'),
        "VR %",
        ""
    )

    #columnas a eliminar
    #cols_to_drop = ['fk_RegionSku', 'Region']
    cols_to_drop = ['fk_RegionSku', 'Region', 'npi_year', 'sale_year'] 
    df_processed.drop(columns=[col for col in cols_to_drop if col in df_processed.columns], inplace=True)
    
    return df_processed

def assign_num_batteries(df_processed,df_md_product):
    """
    Asigna la cantidad de baterías por SKU y calcula el total de baterías vendidas.

    Realiza un Left Join entre el DataFrame de transacciones y el Maestro de Productos 
    utilizando la clave SKU.

    Args:
        df_processed (pd.DataFrame): DataFrame principal (ej. Sales) con la clave 'fk_SKU' 
                                     y la métrica 'Units Sold'.
        df_md_product (pd.DataFrame): Maestro de Productos con 'SKU' y 'Batteries Qty'.

    Returns:
        pd.DataFrame: El DataFrame modificado con las columnas 'Batteries Qty' y 
                      'Num Batteries Sales'.
    """
    df_processed['fk_SKU'] = df_processed['fk_SKU'].astype(str).str.upper().str.strip()
    df_md_product['SKU'] = df_md_product['SKU'].astype(str).str.upper().str.strip()
    df_md_product = df_md_product.drop_duplicates(subset=['SKU'])
    df_processed=pd.merge(
        df_processed,
        df_md_product[['SKU','Batteries Qty']],
        how='left',
        left_on='fk_SKU',
        right_on='SKU',
    )
    df_processed['Batteries Qty']=df_processed['Batteries Qty'].fillna(0)
    df_processed['Batteries Qty'] = pd.to_numeric(
        df_processed['Batteries Qty'], errors='coerce'
    ).fillna(0).astype(int)
    
    df_processed['Units Sold']=df_processed['Units Sold'].fillna(0)
    df_processed['Units Sold']=df_processed['Units Sold'].astype(int)
    
    df_processed['Num Batteries Sales']=df_processed['Batteries Qty']*df_processed['Units Sold']
    cols_to_drop = ['SKU','Batteries Qty']
    df_processed.drop(columns=[col for col in cols_to_drop if col in df_processed.columns], inplace=True)
    
    return df_processed

def assign_NSV_NPI_w_Combo(df_processed,df_filter_npi):
    """
    Calcula las Ventas Netas ajustadas por el factor 'Combo %' (asociado a NPI/promociones).
    
    El cruce se realiza a nivel de la clave compuesta: Año Fiscal, País y SKU.

    Args:
        df_processed (pd.DataFrame): DataFrame principal de ventas/demanda. Debe contener 
                                     'fk_year_month', 'fk_Country', 'fk_SKU' y 'NSV'.
        df_filter_npi (pd.DataFrame): Tabla de referencia NPI/Combo, conteniendo 
                                      'fk_YearCountrySku' y 'Combo %'.

    Returns:
        pd.DataFrame: El DataFrame modificado con la columna calculada 
                      'Net Sales NPI w/Combo'.
    """
    df_processed['fk_YearCountrySku']=(df_processed['fk_year_month'].str[:4]+'-'+
                                       df_processed['fk_Country']+'-'+
                                       df_processed['fk_SKU'])
    df_processed['fk_YearCountrySku']=df_processed['fk_YearCountrySku'].str.upper().str.strip()
    df_filter_npi['fk_YearCountrySku']=df_filter_npi['fk_YearCountrySku'].str.upper().str.strip()
    df_filter_npi = df_filter_npi.drop_duplicates(subset=['fk_YearCountrySku'])
    df_processed=pd.merge(
        df_processed,
        df_filter_npi[['fk_YearCountrySku','Combo %']],
        how='left',
        left_on='fk_YearCountrySku',
        right_on='fk_YearCountrySku'
    )
    df_processed['Combo %'] = pd.to_numeric(df_processed['Combo %'], errors='coerce')
    df_processed['Combo %']=df_processed['Combo %'].fillna(1)
    df_processed['Combo %']=df_processed['Combo %'].astype(float)
    df_processed['NSV']=df_processed['NSV'].fillna(0)
    df_processed['NSV']=df_processed['NSV'].astype(float)
    df_processed['Net Sales NPI w/Combo']=df_processed['NSV']*df_processed['Combo %']
    df_processed['Net Sales NPI w/Combo']=df_processed['Net Sales NPI w/Combo'].fillna(0)
    cols_to_drop = ['fk_YearCountrySku','Combo %']
    df_processed.drop(columns=[col for col in cols_to_drop if col in df_processed.columns], inplace=True)
    return df_processed

def assign_fk_YearRegionSku(df_processed, df_country):
    """
    Asigna la clave compuesta 'Año-Región-SKU' optimizada para 2026.
    """
    # Preparación de la tabla maestra (df_country)
    # Limpieza proactiva: evitamos problemas de mayúsculas/espacios antes de crear el índice
    
    df_processed=assing_region(df_country,df_processed)

    # Gestión de nulos (Crucial para que la llave no se rompa)
    # Si un país no existe en la maestra, asignamos 'UNKNOWN' para evitar llaves rotas
    df_processed['Region'] = df_processed['Region'].fillna('UNKNOWN')

    # Creación de la clave compuesta
    # Usamos .astype(str) para prevenir errores si fk_SKU o el año vienen como números
    df_processed['fk_YearRegionSku'] = (
        df_processed['fk_year_month'].astype(str).str[:4] + '-' +
        df_processed['Region'] + '-' +
        df_processed['fk_SKU'].astype(str)
    ).str.upper().str.strip()

    # 5. Limpieza
    df_processed.drop(columns=['Region'], inplace=True)

    return df_processed

def sodimac(df_processed,df_customers):
     """
    Clasifica ventas según la presencia de 'sodimac' en el nombre del cliente.

    Args:
         df_processed (pd.DataFrame): Ventas con 'fk_Sold_To_Customer_Code'.
         df_customers (pd.DataFrame): Referencia con
             'fk_Sold-To Customer Code' y 'Sold-To Customer Name'.

     Returns:
         pd.DataFrame: Resultado con 'Sodimac' igual a 'Sodimac' u 'Others',
             sin el código ni el nombre incorporados desde la referencia.
     """
       
     df_processed['fk_Sold_To_Customer_Code']=df_processed['fk_Sold_To_Customer_Code'].astype(str).str.lower().str.strip()
     df_customers['fk_Sold-To Customer Code']=df_customers['fk_Sold-To Customer Code'].astype(str).str.lower().str.strip()
     df_customers=df_customers.drop_duplicates('fk_Sold-To Customer Code')

     df_processed=pd.merge(
          df_processed,
          df_customers[['fk_Sold-To Customer Code','Sold-To Customer Name']],
          left_on='fk_Sold_To_Customer_Code',
          right_on='fk_Sold-To Customer Code',
          how='left'

     )

     

     df_processed['Sodimac'] = np.where(
        df_processed['Sold-To Customer Name'].str.contains('sodimac', case=False, na=False),
        'Sodimac',
        'Others'
        )

     df_processed=df_processed.drop(columns=['fk_Sold-To Customer Code','Sold-To Customer Name'])

     return df_processed





