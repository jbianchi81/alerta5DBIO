import {Feature, Geometry, Polygon} from './geometry_types' 
import {Observacion, Serie} from './a5_types'
import {Pool, Client} from 'pg'
import { Position, FeatureCollection, Feature } from 'geojson'
import {Variable as variable} from 'a5base/variable'
import {BaseArray, baseModel} from 'a5base/baseModel'
import { SeriesFilter } from './accessors/accessor_utils'

type SeriesType = "puntual" | "areal" | "raster"

export type ObservacionDict = {
    timestart : Date,
    timeend ? : Date,
    valor : number | Buffer | string,
    series_id ? : number,
    id? : number
    tipo?: "puntual" | "areal" | "raster",
    timeupdate?: string | Date
}

export class observacion extends baseModel implements Observacion {
    constructor(args: ObservacionDict)
    timestart : Date
    timeend : Date
    valor : number | Buffer
    series_id ? : number
    id? : number
    tipo : "puntual" | "areal" | "raster"
    timeupdate? : Date

    static create(observaciones : ObservacionDict[], tipo? : string, series_id?: number, options?: {skip_nulls?: boolean, no_update?: boolean}, client? : Client) : Promise<observacion[]>
}

export class observaciones extends BaseArray {
    constructor(args: ObservacionDict[]|observacion[])
    async create(options? : any, client? : Client) : Promise<ObservacionDict[]>
}

export type ObservacionRaster = {
    timestart : Date,
    timeend ? : Date,
    valor : Buffer,
    series_id ? : number
}

export type Red = {
    id : number
    nombre : string
    tabla_id : string
    public ? : boolean
    public_his_plata ? : boolean
}

export type Location = {
    id ? : number,
    nombre : string,
    geom : Geometry,
    [x : string] : unknown,
    red ? : Red
}

export interface EstacionDict extends Location {
    id_externo : string
    provincia ? : string
    pais ? : string
    rio ? : string
    has_obs ? : boolean
    tipo ? : string
    automatica ? : boolean
    habilitar ? : boolean
    propietario ? : string
    abreviatura ? : string
    URL ? : string
    localidad ? : string
    real ? : boolean
    nivel_alerta ? : number
    nivel_evacuacion ? : number
    nivel_aguas_bajas ? : number
    altitud ? : number
    public ? : boolean
    cero_ign ? : number
    ubicacion ? : string
    drainage_basin ? : Geometry
    tabla: string
    observaciones?: string
}

interface EstacionFilter {
    id? : numnber[]
    unid?: number|numnber[]
    estacion_id?: number|numnber[]
    id_externo?: string|string[]
    tabla?: string|string[]
    tabla_id?: string|string[]
    red_id?: number|number[]
    nombre?: string
    distrito?: string
    pais?: string
    has_obs?: boolean
    real?: boolean
    habilitar?: boolean
    tipo?: string
    has_prono?: boolean
    rio?: string
    geom?: Geometry
    propietario?: string
    automatica?: boolean
    ubicacion?: string
    localidad?: string
    tipo_2?: string
    abrev?: string
    limit?: number
    offset?: number
}

interface ReadOptions {
    pagination?: boolean
    get_drainage_basin?: boolean
}

interface CreateOptions {
    no_update?: boolean
    no_update_id?: boolean
}

export class escena extends baseModel{
    constructor(args : Escena);
    id ? : number
    nombre : string
    geom : Geometry
    async getId(pool? : Pool, client?: Client) : Promise<void>
    toString() : string
    toCSV() : string
    toCSVLess() : string
    toJSON() : Escena
    static async read(
        filter : number|{id: number}|{nombre?: string, geom?: geometry}, 
        options? : {no_geom?: boolean}, 
        user_id? : string, 
        client? : Client
    ) : Promise<this|this[]>
    async create() : Promise<this|void>
    static async create(escenas : escena[]) : escena[]
    async delete(client?: Client) : this
    static async delete(filter : {id?: number|number[]}, options?:{no_geom?: boolean}, client?: Client)
}

export class estacion extends baseModel{
    constructor(args : EstacionDict);
    id_externo : string
    provincia ? : string
    pais ? : string
    rio ? : string
    has_obs ? : boolean
    tipo ? : string
    automatica ? : boolean
    habilitar ? : boolean
    propietario ? : string
    abreviatura ? : string
    URL ? : string
    localidad ? : string
    real ? : boolean
    nivel_alerta ? : number
    nivel_evacuacion ? : number
    nivel_aguas_bajas ? : number
    altitud ? : number
    public ? : boolean
    cero_ign ? : number
    ubicacion ? : string
    drainage_basin ? : Geometry
    tabla: string
    id ? : number
    nombre : string
    geom : Geometry
    observaciones? : string
    [key: string]: string | number;
    async getId(pool? : Pool, client? : Client) : Promise<void>
    async getEstacionId(pool? : Pool, client? : Client) : Promise<void>
    toString() : string
    toCSV() : string
    toCSVLess() : string
    toJSON() : EstacionDict
    toGeoJSON() : FeatureCollection
    static toGeoJSON() : FeatureCollection
    static fromGeoJSON(
		geojson_file : string,
		nombre_property : string = "nombre",
		id_property : string = "id",
		tabla? : string
    ) : this[]
    static parseGeoJsonFeatureEstacion(
        feature : Feature, 
        nombre_property : string="nombre", 
        id_property : string="id", 
        tabla? : string
    ) : this
    isWithinPolygon(polygon : Geometry) : boolean
    static async read(
        filter : number|{id: number}, 
        options : ReadOptions, 
        user_id? : string, 
        client? : Client
    ) : Promise<this>
    static async read(
        filter : EstacionFilter={}, 
        options : ReadOptions, 
        user_id? : string, 
        client? : Client
    ) : Promise<this[]>
    static async read(
        filter : number|{id: number}|EstacionFilter={}, 
        options : ReadOptions, 
        user_id? : string, 
        client? : Client
    ) : Promise<this|this[]>
    async create(
        options? : CreateOptions
    ) : Promise<void>
    static async create(
        data : this[],
        options : CreateOptions
    ) : Promise<this[]>
    async update(fields : Record<string, any>={}) : Promise<this>
    async updateId(
        id : number, 
        client?: Client
    ) : Promise<void>
    async delete() : Promise<this>
    static async delete(filter : EstacionFilter) : Promise<this[]>
    static async getDrainageBasins(
        filter : {estacion_id?: number|number[], area_id?: number|number[]}={},
        client? : Client
    ) : Promise<FeatureCollection>
    async getDrainageBasin(client?: Client) : Promise<void>
}

export type SeriesDateRange = {
    timestart : Date,
    timeend : Date,
    count : number,
    data_availability ? : "N" | "S" | "H" | "C" | "NRT" | "RT"  | "H+S" | "C+S" | "NRT+S" | "RT+S"
}

export type VariableDict = {

    /** unique int id */
    id? : number,

    /** varchar id of max length=6 */
    var? : string,

    /** Nombre de la variable */
    nombre? : string,

    /** Abreviatura de la variable */
    abrev? : string,

    /** tipo de la variable */
    type? : string,
    
    /** tipo de dato de la variable según ODM */
    datatype? : string,
    
    /** tipo de valor de la variable según ODM */
    valuetype? : string,
    
    /** categoría general de la variable según ODM */
    GeneralCategory? : string,
    
    /** nombre de la variable según ODM */
    VariableName? : string,

    /** Medio de muestreo según ODM */
    SampleMedium? : string,

    /** id de unidades por defecto */
    def_unit_id? : number,
    
    /** soporte temporal de la medición */
    timeSupport? : string | IntervalDict,

    def_hora_corte? : string | IntervalDict
}

export type MonthlyStats = {
    tipo : SeriesType,
    series_id : number,
    mon : number,
    count : number,
    min : number,
    max : number,
    mean : number,
    p01 : number,
    p10 : number,
    p50 : number,
    p90 : number,
    p99 : number,
    timestart : Date,
    timeend : Date
}


export interface Area extends Location {
    exutorio ? : Geometry
}

interface AreasFilter {
    id?: number|number[]
    nombre?: string,
    unid?: number|number[]
    geom?: Geometry
    exutorio?: Geometry
    exutorio_id?: number|number[]
    activar?: boolean
    mostrar?: boolean
}

export interface Escena extends Location {
}

export type ProcedimientoDict = {

    /** id del Procedimiento */
    id : number,
    
    /** Nombre del Procedimiento */
    nombre? : string,
    
    /** Nombre abreviado del Procedimiento */
    abrev? : string,

    /** descripción del Procedimiento */
    descripcion? : string
}

interface ProcedimientoFilter {
    id?: number[]
    nombre?: string
    abrev?: string
    descripcion?: string
}

export class procedimiento  extends baseModel {
    id: number
    nombre: string
    abrev: string
    descripcion: string
    constructor(args : ProcedimientoDict)
    async getId(pool : Pool, client : Client) : Promise<void>
    toString() : string
    toCSV() : string
    toCSVLess() : string
    toJSON() : EstacionDict
    static async read(
        filter : {id: number}, 
        options?: ReadOptions, 
        client?: Client
    ) : Promise<this>
    static async read(
        filter : ProcedimientoFilter={}, 
        options?: ReadOptions, 
        client?: Client
    ) : Promise<this[]>
    // static async read(
    //     filter : number|{id: number}|ProcedimientoFilter={}, 
    //     options?: ReadOptions, 
    //     client?: Client
    // ) : Promise<this[]|this>
}

export type UnidadesDict = {
    
    /** id de la unidades */
    id? : number,

    /** Nombre de las unidades */
    nombre? : string,

    /** Nombre abreviado de las unidades */
    abrev? : string,

    /** ID de unidades según ODM */
    UnitsID? : number,

    /** tipo de unidades según ODM */
    UnitsType? : string
}

interface UnidadesFilter {
    id? : number[],
    nombre?: string
    abrev?: string
    UnitsID?: number
    UnitsType?: string
}

export class unidades extends baseModel {
    constructor(args : UnidadesDict)
    id : number
    nombre:  string
    abrev: string
    UnitsID : number
    UnitsType : string
    async getId(pool : Pool, client : Client) : Promise<void>
    toString() : string
    toCSV() : string
    toCSVLess() : string
    toJSON() : UnidadesDict
    static async read(
        filter : number|{id: number}, 
        options? : ReadOptions, 
        client? : Client
    ) : Promise<this>
    static async read(
        filter : UnidadesFilter={}, 
        options? : ReadOptions, 
        client? : Client) : Promise<this[]>
}

interface TableConstraintDict {
    table_name: string
    constraint_name: string
    constraint_type: string
    column_names: string[]	
}

export class tableConstraint {
	constructor(args : TableConstraintDict) 
    table_name: string
    constraint_name: string
    constraint_type: string
    column_names: string[]
	check(column_names : string[]) : bool
}


export type FuenteDict = {
    
    /** id de la fuente */
    id : number,

    /** nombre de la fuente */
    nombre : string,


    data_table : string,
    
    data_column : string,
    
    /** tipo de la fuente */
    tipo : string,
    
    /** id de procedimiento por defecto de la fuente */
    def_proc_id : number,
    
    /** intervalo temporal por defecto de la fuente */
    def_dt : string | Interval,
    
    /** hora de corte por defecto de la fuente */
    hora_corte : string | Interval,
    
    /** id de unidades por defecto de la fuente */
    def_unit_id : number,
    
    /** id de variable por defecto de la fuente */
    def_var_id : number,
    
    fd_column : string,
    
    mad_table : string,
    
    /** factor de escala por defecto de la fuente */
    scale_factor : number,
    
    /** offset por defecto de la fuente */
    data_offset : number,

    /** altura de pixel por defecto de la fuente */
    def_pixel_height :  number,
    
    /** ancho de pixel por defecto de la fuente */
    def_pixel_width : number,

    /** tipo de dato del pixel */
    def_pixeltype : string,

    /** código SRID de georeferenciación por defecto de la fuente */
    def_srid : number,

    /** extensión espacial de la fuente */
    def_extent : Geometry,

    date_column : string,
    
    /** descripción de la fuente */
    abstract : string,

    /** ubicación del origen de la fuente */
    source : string,

    public : boolean
}

interface FuenteFilter {
    id? : number|number[]
    /** nombre de la fuente */
    nombre? : string
    data_table? : string    
    data_column? : string    
    /** tipo de la fuente */
    tipo? : string    
    /** id de procedimiento por defecto de la fuente */
    def_proc_id? : number    
    /** intervalo temporal por defecto de la fuente */
    def_dt? : string | Interval    
    /** hora de corte por defecto de la fuente */
    hora_corte? : string | Interval    
    /** id de unidades por defecto de la fuente */
    def_unit_id? : number    
    /** id de variable por defecto de la fuente */
    def_var_id? : number    
    fd_column? : string    
    mad_table? : string
    /** factor de escala por defecto de la fuente */
    scale_factor? : number    
    /** offset por defecto de la fuente */
    data_offset? : number
    /** altura de pixel por defecto de la fuente */
    def_pixel_height? :  number    
    /** ancho de pixel por defecto de la fuente */
    def_pixel_width? : number
    /** tipo de dato del pixel */
    def_pixeltype? : string
    /** código SRID de georeferenciación por defecto de la fuente */
    def_srid? : number
    /** extensión espacial de la fuente */
    def_extent? : Geometry
    date_column? : string    
    /** descripción de la fuente */
    abstract? : string
    /** ubicación del origen de la fuente */
    source? : string
    public? : boolean
}

export class fuente extends baseModel {
    constructor(args : FuenteDict)
    id : number
    /** nombre de la fuente */
    nombre : string
    data_table : string    
    data_column : string    
    /** tipo de la fuente */
    tipo : string    
    /** id de procedimiento por defecto de la fuente */
    def_proc_id : number    
    /** intervalo temporal por defecto de la fuente */
    def_dt : string | Interval    
    /** hora de corte por defecto de la fuente */
    hora_corte : string | Interval    
    /** id de unidades por defecto de la fuente */
    def_unit_id : number    
    /** id de variable por defecto de la fuente */
    def_var_id : number    
    fd_column : string    
    mad_table : string
    /** factor de escala por defecto de la fuente */
    scale_factor : number    
    /** offset por defecto de la fuente */
    data_offset : number
    /** altura de pixel por defecto de la fuente */
    def_pixel_height :  number    
    /** ancho de pixel por defecto de la fuente */
    def_pixel_width : number
    /** tipo de dato del pixel */
    def_pixeltype : string
    /** código SRID de georeferenciación por defecto de la fuente */
    def_srid : number
    /** extensión espacial de la fuente */
    def_extent : Geometry
    date_column : string    
    /** descripción de la fuente */
    abstract : string
    /** ubicación del origen de la fuente */
    source : string
    public : boolean
    async getId(pool : Pool, client : Client) : Promise<void>
    getConstraint(column_names : string[]) : tableConstraint
    hasConstraint(column_names : string[]) : boolean
    hasDateConstraint() : boolean
    hasDateFdConstraint() : boolean
    toString() : string
    toCSV() : string
    toCSVLess() : string
    toJSON() : FuenteDict
    static async read(
        filter : number|{id: number},
        options? : {},
        client?: Client) : Promise<this>
    static async read(
        filter : FuenteFilter={},
        options? : {},
        client?: Client) : Promise<this[]>
    static async read(
        filter : number|{id: number}|FuenteFilter={},
        options? : {},
        client?: Client) : Promise<this|this[]>
    static async create(fuentes : this[]=[]) : Promise<this[]>
    async update(
        params : Record<string, any>={}, 
        client? : Client
    ) : Promise<this>
    async create(
        options : {create_cube_table?: boolean}={}, 
        client? : Client
    ) : Promise<this|void>
    async delete(
        options : {drop_cube_table: boolean}={}, 
        client? : Client
    ) : Promise<this>
    static async delete(
        filter : FuenteFilter={},
        options : {drop_cube_table: boolean}={}, 
        client? : Client
    ) : Promise<this[]>
    async checkTableExists(
        table_schema : string='public', 
        client?: Client
    ) : Promise<boolean>
    async createCubeTable(
        schema_name : string="public", 
        client? : Client
    ) : Promise<void>
    static getUserAccessClause(
        user_id : string, 
        source_id_field : string="fuentes.id"
    ) : string    
}

export type PronosticoDict = {
    tipo? : "puntual" | "areal" | "raster"

    series_id? : number
    
    /** fecha-hora inicial del pronóstico */
    timestart : Date
    
    /** fecha-hora final del pronóstico */
    timeend ? : Date

    /** valor del pronóstico */
    valor : number | Buffer | string

    /** calificador opcional para diferenciar subseries */
    qualifier ? : string

}

export type SerieAbstracta = {
    tipo : SeriesType,
    id ? : number, 
    var : VariableDict,
    procedimiento : ProcedimientoDict,
    unidades : UnidadesDict,
    date_range ? : SeriesDateRange,
    monthlyStats ? : MonthlyStats,
    beginTime ? : Date,
    endTime ? : Date,
    count ? : number,
    minValor ? : number,
    maxValor ? : number,
    observaciones ? : Array<ObservacionDict>|Array<ObservacionRaster>,
    pronosticos ? : Array<PronosticoDict>
}

export interface SerieDict extends SerieAbstracta {
    estacion : estacion | EstacionDict | Area | Escena
    fuente ? : FuenteDict,
}

interface MnemosRecord {
    codigo_de_estacion : string
    codigo_de_variable : string
    dia : number
    mes : number
    anio : number
    hora : number
    minuto : number
    valor : number|number[]
}

export interface PercentilDict {
    tipo : SeriesType
    series_id : number
    percentile : number
    valor : number
    timestart : Date
    timeend : Date
    count : number
}

export class percentil extends baseModel {
    constructor(args : PercentilDict)
    tipo : SeriesType
    series_id : number
    percentile : number
    valor : number
    timestart : Date
    timeend : Date
    count : number
    toString() : string
    toCSV(tipo? : SeriesType,series_id?: number) : string
    toCSVless(tipo? : SeriesType,series_id?: number) : string
} 

export interface PercentilesDict {
    tipo : SeriesType
    series_id : number
    percentiles : PercentilDict[]
}

export class percentiles extends baseModel {
    constructor(args : PercentilesDict)
    tipo : SeriesType
    series_id : number
    percentiles : percentil[]
    toString() : string
    toCSV() : string
    toCSVless() : string
}

interface DailyDifferenceStatsDict {
    series_id : number
    n : number
    min_diff : number
    q1 : number
    median : number
    mean_diff : number
    q3 : number
    p95 : number
    p99 : number
    p995 : number
    p998 : number
    p999 : number
    max_diff : number
    stddev_diff : number
}

export class serie extends baseModel implements Serie {
    constructor(args: SerieDict)
    id: number
    tipo: SeriesType
    estacion: estacion
    estacion_id: number
    var: variable
    var_id: number
    procedimiento: procedimiento
    proc_id: number
    unidades: unidades
    unit_id: number
    fuente?: fuente
    fuentes_id?: number
    beginTime? : Date
    endTime?: Date
    count?: number
	minValor?: number
	maxValor?: number
    date_range?: {
        timestart: Date,
        timeend: Date,
        count: number
    }
    observaciones?: observaciones
    toJSON() : SerieDict
    toJSONless() : {
        tipo: SeriesType, 
        id: number, 
        estacion_id: number, 
        var_id: number, 
        proc_id: number, 
        unit_id: number,
        fuentes_id?: number
    }
    toString() : string
    toKVP(options : {
        delimiter?: string,
        no_comment?: boolean,
        single_line?: boolean
    }={}) : string
    toGmd() : string
    getCSVHeader(options={
        delimiter?: string,
        print_observaciones?: boolean
    }) : string[]
    toCSV(options={
        delimiter?: string,
        print_observaciones?: boolean
    }) : string|string[]
    toCSVcat(options={
        delimiter?: string
    }) : string
    toCSVless() : string
    toMnemos() : string
    arr2csv(arr : MnemosRecord[]) : string
    async getId(
        default_to_next : bool=true, 
        pool?: Pool, 
        client?: Client
    ) : Promise<void|number>
    async getStats(client? : Client) : Promise<this>
    getDateRange(
        pool? : Pool, 
        client?: Client
    ) : Promise<{
            timestart: undefined,
            timeend: undefined,
            count: 0
        } | true>
    tipo_guess() : void
    idIntoObs() : void
    getWeibullPercentiles(
        reference_timestart : Date=new Date("1991-01-01"),
        reference_timeend : Date=new Date("2021-01-01"),
        percentage_complete_threshold : number=60,
        as_array : boolean=true
    ) : void
    set(changes : Record<string, any>={}) : void
    getDateRangeTable(options={guardadas?: boolean}) : string
    static getDateRangeTable(
        tipo : SeriesType="puntual",
        options: { guardadas?: boolean}={}
    ) : string
    static async refreshDateRange(
        tipo : SeriesType="puntual",
        options: { guardadas?: boolean}={}, 
        client?: Client
    ) : Promise<QueryResult<any>>
    async refreshDateRange(
        options: { guardadas?: boolean}={}, 
        client?: Client
    ) : Promise<QueryResult<any>>
    getSeriesTable() : string
    static getSeriesTable(tipo : SeriesType) : string
    static getFeatureIdColumn(tipo : SeriesType) : string
    async create(options? : {
        refresh_date_range?: boolean
        series_metadata?: boolean
    }) : Promise<this>
    static async refreshJsonView(client?: Client) : Promise<void>
    static async create(
        series : this[],
        options : {
            refresh_date_range?: boolean,
            series_metadata?: boolean,
            all?: boolean,
            upsert_estacion?: boolean,
            generate_id?: boolean,
            no_update?: boolean
        }={},
        client?: Client
    ) : Promise<this[]>
    static async read(
        filter : number|{id: number}|SeriesFilter={},
        options: {
            no_metadata?: boolean,
            pagination?: boolean,
            format?: string,
            print_observaciones?: boolean,
            guardadas?: boolean,
            no_data?: boolean,
            getWeibullPercentiles?: boolean,
            getStats?: boolean,
            getMonthlyStats?: boolean,
            getPercentiles?: boolean
        }={}, 
        client?: Client
    ) : Promise<this|this[]>
    // static async getPercentiles(
    //     tipo : SeriesTypeOptions="puntual",
    //     series_id? : number|number[],
    //     percentiles? : number|number[],
    //     isPublic?: boolean, 
    //     client?: Client
    // ) : Promise<percentiles[]>
    async update(changes: Record<string, any>={}, client?: Client) : Promise<void|this>
    updateQuery(changes: Record<string, any>={}={}) : string
    static async delete(
        filter : SeriesFilter={},
        options:{}={},
        client?: Client
    ) : Promise<this[]>
    async delete(client?: Client) : Promise<void|this>
    aggregateMonthly(
        timestart : Date,
        timeend : Date,
        agg_function : string="acum",
        precision : number=2,
        time_support?: Interval|string,
        expression?: string,
        min_obs : number=15,
        inst? : boolean,
        date_offset : number=0,
        utc : boolean=false
    ) : void | {
        timestart: Date,
        timeend: Date
    }[]
    aggregateTimeStep(
        timestart : Date,
        timeend : Date,
        time_step : Interval|string,
        agg_function : string="acum",
        precision : number=2,
        time_support? : Interval|string,
        expression?: string,
        min_obs :number=15,
        inst?: boolean,
        dest_series_id?: number,
        offset?: Interval|string,
        utc?:boolean
    ) : void | observaciones
    async createObservaciones(
        client?: Client, 
        options={no_returning?: boolean}
    ) : Promise<observaciones>
    createObservacionesQuery(
        options : {
            no_update?: boolean,
            update_obs_metadata?: boolean
        }={}
    ) : string
    setObservaciones(observaciones : observaciones|ObservacionDict[]) : void
    async getObservaciones(
        timestart : Date,
        timeend : Date,
        inline : boolean=true
    ) : Promise<void|observaciones>
    filterSerie(filter : SeriesFilter={}) : boolean
    static async getDerivedSerie(
		tipo : SeriesType="puntual",
		series_id : number,
		timestart : Date,
		timeend : Date,
		method : string="expression",
		expression : string="${valor_0}",
		join_type : string="left",
		output_series_id? : number = undefined,
		create_observaciones : boolean = false,
		unit_id? : number = undefined
	) : Promise<this>
    static computeExpression(
		series : this[]=[],
		method : string="expression",
		expression : string="${valor_0}",
		join_type : string="left",
		output_series_id? : number=undefined,
		unit_id? : number=undefined
	) : this
    async setPercentilesRef(client?: Client) : Promise<void>
    async toAreal(
        areas_filter : AreasFilter={},
        options: {
            coef?: number,
            upload?: boolean,
            no_update?: boolean,
            location?: string
        }={},
		obs_filter?: {
            timestart: Date,
            timeend: Date
        }
    ) : Promise<this|this[]>
    async toRaster(
        output_file : string, 
        write_index_file : boolean=true,
        obs_filter?: {
            timestart: Date,
            timeend: Date
        }
    ) : Promise<void>
    static async toRaster(
		series_id: number,
		timestart: Date,
		timeend: Date,
		output_file: string,
		write_index_file: boolean=true,
		client?: Client,
		max_rows?: number
	) : Promise<{
      cover_file: string,
      dates_file: string
    }>
    static async getDailyDifferenceStats(
        series_id: number, 
        timestart: Date, 
        timeend: Date
    ) : Promise<DailyDifferenceStatsDict>
}

export interface SeriePuntual extends SerieAbstracta {
    estacion : EstacionDict,
    fuente : undefined,
    observaciones ? : Array<ObservacionDict>
}

export interface SerieAreal extends SerieAbstracta {
    estacion : Area,
    fuente : FuenteDict,
    observaciones ? : Array<ObservacionDict>
}

export interface SerieRaster extends SerieAbstracta {
    estacion : Escena,
    fuente : FuenteDict,
    observaciones ? : Array<ObservacionRaster>
}

export interface SerieOnlyIds {
    tipo: SeriesType
    id ? : number
    estacion_id : number
    var_id : number
    unit_id : number
    proc_id : number
    fuentes_id ? : number
}

export interface Interval {
    milliseconds ? : number
    seconds ? : number
    minutes ? : number
    hours ? : number
    days ? : number
    months ? : number
    years ? : number
    toEpoch() : number
    getKey() : string
    getValue() : number
}

export type SerieProno = {
    series_table: "series" | "series_areal" | "series_rast"
    series_id : number
    cor_id?: number
    pronosticos: PronosticoDict[]
}

export type CorridaDict = {
    forecast_date : Date
    series: SerieProno[]
    cal_id: number

}

interface AsociacionDict {
    id: number;
    source_tipo: string;
    source_series_id: number;
    dest_tipo: string;
    dest_series_id: number;
    agg_func: string;
    dt: string | Interval;
    t_offset?: string | Interval;
    precision?: number;
    source_time_support?: string | Interval;
    source_is_inst?: boolean;
    habilitar?: boolean;
    expresion?: string;
    cal_id?: number;
}

interface GetAsociacionesFilter {
    id?: number | number[]
    source_tipo?: SeriesType 
    source_series_id?: number | number[]
    source_estacion_id?: number | number[]
    dest_estacion_id?: number | number[]
    provider_id?: number | number[]
    tabla_id?: number | number[]
    tabla?: number | number[]
    source_var_id?: number | number[]
    source_proc_id?: number | number[]
    dest_tipo?: SeriesType 
    dest_series_id?: number | number[]
    dest_var_id?: number | number[]
    dest_proc_id?: number | number[]
    agg_func?: string
    dt?: string | Interval
    t_offset?: string | Interval
    habilitar?: boolean
    cal_id?: number | number[]
}

interface GetAsociacionesOptions {
    agg_func?: string
    dt?: string | Interval
    t_offset?: string | Interval
}

interface RunAsociacionesOptions {
    inst?: boolean
    no_insert?: boolean
    no_send_data?: boolean
    no_insert_as_obs?: boolean   
}

export class asociacion extends baseModel {
    id: number;
    source_tipo: SeriesType;
    source_series_id: number;
    dest_tipo: SeriesType;
    dest_series_id: number;
    agg_func: string;
    dt: Interval;
    t_offset: Interval;
    precision: number;
    source_time_support: Interval;
    source_is_inst: boolean;
    habilitar: boolean;
    expresion: string | null;
    cal_id: number | null;

    constructor(data: AsociacionDict);

    create(client?: Client): Promise<asociacion>;

    static create(
        data: AsociacionDict[],
        options?: unknown,
        client?: Client
    ): Promise<asociacion[]>;

    static read(
        filter?: GetAsociacionesFilter,
        options?: GetAsociacionesOptions,
        client?: Client
    ): Promise<asociacion[]>;

    delete(client?: Client): Promise<asociacion>;

    static delete(
        filter: GetAsociacionesFilter,
        options?: unknown,
        client?: Client
    ): Promise<asociacion[]>;

    run(
        filter?: GetAsociacionesFilter,
        options?: RunAsociacionesOptions
    ): Promise<unknown>;
}


interface GetRegularSeriesOptions {
    t_offset? : string | Interval
    aggFunction? : string
    inst? : boolean
    timeSupport? : string | Interval
    precision? : number
    min_time_fraction? : string | Interval
    insertSeriesId? : boolean
    timeupdate?: Date
    no_insert_as_obs? : boolean
    source_time_support? :string | Interval
}

export class pronostico extends baseModel implements PronosticoDict {

    constructor(args: PronosticoDict)
    timestart : Date
    timeend : Date
    valor : number | Buffer
    series_id ? : number
    id? : number
    tipo : "puntual" | "areal" | "raster"
    timeupdate? : Date
    qualifier? : string
    getTipo() : string
    static 	getTipo(series_table : string="series") : string
    toObservacion(series_id? : number, tipo? : string) : observacion
    toString() : string
    toCSV() : string
    toCSVLess() : string
    toRaster(output_file : string) : void
    static async create(pronosticos : PronosticoDict[], options? : {tipo? : string, cor_id?: number, no_send_data?: boolean}, client? : Client) : Promise<pronostico[]>
    fromRaster(input_file : string) : pronostico
    static async delete(filter : {
            cor_id? : number|number[],
            cal_id? : number|number[],
            forecast_date? : Date,
            timestart? : Date,
            timeend? : Date,        
            series_id? : number|number[],
            estacion_id? : number|number[],
            var_id? : number|number[],
            tipo? : string,
            fuentes_id? : number|number[],
            tabla? : string|string[],
            qualifier? : string|string[]
        }={},
        options : {
            only_sim? : boolean,
            no_send_data? : boolean
        }={}
    ) : Promise<pronostico[]|void>
    static async read(
        filter: {
            cor_id?: number | number[],
            cal_id?: number | number[],
            forecast_timestart?: Date,
            forecast_timeend?: Date,
            forecast_date?: Date,
            timestart?: Date,
            timeend?: Date,
            qualifier?: string | string[],
            estacion_id?: number | number[],
            var_id?: number | number[],
            isPublic?: boolean,
            series_id?: number | number[],
            grupo_id?: number | number[],
            model_id?: number | number[],
            tipo?: string,
            tabla?: string | string[],
        } = {},
        options: {
            includeProno?: boolean,
            series_metadata?: boolean,
            group_by_qualifier?: boolean
        } = {},
        client?: Client) : Promise<pronostico[]>
}

export interface SerieTemporalSimDict {
    series_table? : "series" | "series_areal" | "series_rast"
    series_id? : number
    cor_id? : number
    cal_id? : number
    forecast_date? : Date
    qualifier?: string
    pronosticos : pronostico[] | PronosticoDict[]
    var_id?: number
    proc_id?: number
    unit_id?: number
    fuentes_id?: number
    begin_date?: Date
    end_date?: Date
    qualifiers?: string[]
    count?: number
    estacion_id?: number
    tabla?: string
    red_id?: number
    timeSupport?: Interval | string
}

export class SerieTemporalSim extends baseModel implements SerieTemporalSimDict{
	constructor(data : SerieTemporalSimDict)
    series_table: "series" | "series_areal" | "series_rast"
    series_id: number
    cor_id?: number
    cal_id: number 
    forecast_date: Date
    qualifier?: string
    pronosticos: pronostico[]
    var_id?: number
    proc_id?: number
    unit_id?: number
    fuentes_id?: number
    begin_date?: Date
    end_date?: Date
    qualifiers?: string[]
    count?: number
    estacion_id?: number
    tabla?: string
    red_id?: number
    tipo?: string
    timeSupport?: Interval | string
    metadata?: any
    tipo: "puntual" | "areal" | "raster"
    static async read(
        filter : {
            series_id?: number|number[],
            area_id?: number|number[],
            tabla?: string|string[],
            fuentes_id?: number|number[],
            var_id?: number|number[],
            proc_id?: number|number[],
            unit_id?: number|number[],
            cor_id?: number|number[],
            date?: Date,
            cal_id?: number|number[],
            begin_date?: Date,
            end_date?: Date,
            count?: number,
            qualifier?: string|string[],
            model_id?: number|number[],
            isPublic?: boolean,
            cal_grupo_id?: number|number[],
            forecast_timestart?: Date,
            forecast_timeend?: Date,
            geom?: Geometry
        } = {},
        options : {
            group_by_qualifier?: boolean,
            includeProno?: boolean
        } = {}, 
        client?: Client
    ) : Promise<SerieTemporalSim[]>
}

export class corrida extends baseModel implements CorridaDict {
	constructor(data : CorridaDict)
    id? : number
    forecast_date : Date
    series : SerieTemporalSim[]
    cal_id: number
    async create(options?:any, client?: Client) : Promise<this|void>
    async updateSeriesDateRange(filter?:any, client?: Client) : Promise<void>
}

export class CRUD {
    static async getRegularSeries(
		tipo? : SeriesType = "puntual",
		series_id : number,
		dt? : string | Interval = "1 days",
		timestart : Date,
		timeend : Date,
		options? : GetRegularSeriesOptions={},
		client? : Client, 
		cal_id? : number, 
		cor_id? : number, 
		forecast_date? : Date, 
		qualifier? : string, 
		user_id?: string
    ) : Promise<void | observaciones>

    static async getAsociaciones(
        filter : GetAsociacionesFilter = {source_tipo:"puntual",dest_tipo:"puntual"},
        options : GetAsociacionesOptions = {}, 
        client?: Client, 
        user_id?: string
    ) : Promise<asociacion[]>

    static async runAsociacion(
        id : number,
        filter : {
            timestart: Date,
            timeend: Date,
            cor_id?: number,
            forecast_date?: number,
            qualifier?: string
        },
        options? : RunAsociacionesOptions,
        user_id?: string, 
        client?: Client
    ) : Promise<observaciones|void>

    static async rastExtract(
        series_id:number,
        timestart:Date,
        timeend:Date,
        options: {
            bbox?: Geometry,
            pixel_height?: number,
            pixel_width?: number,
            srid?: number,
            funcion?: 'LAST' | 'FIRST' | 'MIN' | 'MAX' | 'COUNT' | 'SUM' | 'MEAN' | 'RANGE',
            format?: 'GTiff' | 'gtiff' | 'png',
            height?: number,
            width?: number,
            source_time_support?: string,
            min_count?: number,
            min_time?: number,
            insertSeriesId?: number
        },
        isPublic:boolean,
        client:Client,
        cal_id:number,
        cor_id:number,
        forecast_date:Date,
        qualifier:string
    ) : Promise<serie|void>

    static async get_pp_cdp_batch(
        timestart:Date,
        timeend:Date,
        filter: {
            estacion_id?: number,
            proc_id?: number,
            geom?: Geometry,
            red_id?: number,
            unit_id?: number,
            public?: boolean
        },
        options: {
            no_send_data?: boolean,
            agg_func?: "mean" | "avg" | "average" | "min" | "max" | "count" | "diff" | "increment" | "sum" | "nearest" | "array",
            dt?: string,
            t_offset?: string,
            inst?: boolean,
            precision?: number,
            timeSupport?: string,
            min_count?: number,
            min_time_fraction?: number,
            skip_count_control?: boolean,
            output?: string,
            outputdir?: string,
            no_update_areales?: boolean,
            nmin?: number,
            radius1?: number,
            radius2?: number,
            out_x?: number,
            out_y?: number,
            nullvalue?: number,
            method?: "nearest" | "invdist" | "linear",
            target_extent?: number[][],
            roifile?: string,
            srs?: number,
            makepng?: boolean,
            geojsonfile?: string,
            zfield?: string

        },
        upsert:boolean,
        surf_series_id:number
    ) : Promise<observaciones|void>

    static async rastToArealWithZones(
		series_id : number,
		timestart : Date,
		timeend : Date,
		areas_filter : {
            mostrar? : boolean,
            activar? : boolean,
            id? : number|number[],
            unid?: number|number[],
            nombre?: string,
            geom?: Geometry,
            exutorio?: Geometry,
            exutorio_id?: number
        },
		options : {
            upload?: boolean,
            coef?: number,
            no_update?: boolean,
            location?: string
        }
		) : Promise<observacion[]>

    static async getSerie(
        tipo: SeriesType | "rast",
        id: number | string,
        timestart?: Date | string,
        timeend?: Date | string,
        options?: {
            no_metadata?: boolean,
            asArray?: boolean,
            getStats?: boolean,
            getMonthlyStats?: boolean,
            getWeibullPercentiles?: boolean,
            regular?: boolean,
            dt?: string,
            format?: string,
            obs_type?: string
        },
        isPublic?: boolean,
        timeupdate?: Date | string,
        client?: Client,
        user_id?: string
    ) : Promise<Serie | undefined>

    static async rastExtractByArea(
        series_id : number,
        timestart : Date | string,
        timeend : Date | string,
        area : Geometry|string|number,
        options? : {
            funcion?: string,
            force_resample?: boolean,
            only_obs?: boolean
        },
        client?: Client,
        cor_id?: number, 
        cal_id?: number, 
        forecast_date?: Date | string, 
        qualifier?: string, 
        user_id?: string) : Promise<Serie | undefined>
    
    static async rast2areal(
		series_id: number,
		timestart : Date | string,
		timeend : Date | string,
		area :  Geometry|string|number,
		options : {
            no_insert: boolean,
            upsert_as_observaciones: boolean,
            funcion?: string,
            force_resample?: boolean,
            only_obs?: boolean

        }={},
		client?: Client,
		cor_id?: number, 
		cal_id?: number, 
		forecast_date?: Date | string,
		qualifier?: string,
		user_id?: string
    )  : Promise<observacion[] | pronostico[] | undefined>

    static async getEnsemblePercentiles(
        cor_id? : number,
        cal_id? : number,
        forecast_date? : Date,
        percentiles : number[],
        tipo? : "puntual" | "areal",
        series_id?: number|number[],
        qualifiers?: string[],
        timestart? : Date,
        timeend? : Date,
        var_id? : number|number[],
        proc_id? : number|number[],
        unit_id? : number|number[],
        fuentes_id? : number|number[],
        percentile_cont?: boolean,
        insert?: boolean,
        client?: Client
    ) : Promise<PronosticoDict[]>

    static async makeDangerMap(
		input_1_series_id : number,
		input_2_series_id : number,
		input_1_cal_id? : number,
		input_2_cal_id? : number,
		input_1_forecast_date? : Date,
		input_2_forecast_date? : Date,
		timestart? : Date,
		timeend? : Date,
		input_1_qualifier? : string,
		input_2_qualifier? : string,
		thresholds?: number[],
		resolution?: number,
		window_size?: number,
		fuzzy_threshold?: number,
		title?: string,
		output?: string,
        agg_function?: string,
        output_series_id?: number
	) : Promise<ObservacionRaster>
}
