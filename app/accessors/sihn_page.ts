import axios from 'axios';
import { ObservacionDict, observaciones, SerieDict } from '../CRUD';

const series_map = {
    "ATAL": { "series_id": 3344, "estacion_id": 1739 },
    "OYAR": { "series_id": 3312, "estacion_id": 1706 },
    "LPLA": { "series_id": 3314, "estacion_id": 1708 },
    "BSAS": { "series_id": 85, "estacion_id": 85 },
    "SFER": { "series_id": 52, "estacion_id": 52 },
    "MDPL": { "series_id": 3347, "estacion_id": 1742 },
    "PNOR": { "series_id": 3345, "estacion_id": 1740 },
    "PTBL": { "series_id": 39718, "estacion_id": 7396 },
    "PTDS": { "series_id": 39720, "estacion_id": 7398 },
    "PTMY": { "series_id": 39719, "estacion_id": 7397 },
    "QUEQ": { "series_id": 39717, "estacion_id": 7395 },
    "SCLE": { "series_id": 3309, "estacion_id": 1703 },
    "STER": { "series_id": 3346, "estacion_id": 1741 },
    "USHU": { "series_id": 39721, "estacion_id": 7399 }
}

async function getAlturas(codigo_mareografo: string): Promise<any> {
    const url = `https://api.shn.gob.ar/altura-mareas/estaciones/${codigo_mareografo}/alturas`;

    console.debug("GET " + url)
    const response = await axios.get(url, {
        headers: {
            'User-Agent': 'Mozilla/5.0 (X11; Ubuntu; Linux x86_64; rv:156.0) Gecko/20100101 Firefox/156.0',
            'Accept': '*/*',
            'Referer': 'https://www.hidro.gob.ar/',
            'Origin': 'https://www.hidro.gob.ar',
            'Cache-Control': 'no-cache',
            'Pragma': 'no-cache'
        }
    });

    return response.data;
}

function getCodigoMareografo(series_id?: number, estacion_id?: number): [string, number, number] {

    if (!series_id && !estacion_id) {
        throw new Error("Missing series_id or estacion_id")
    }
    for (const [codigo_mareografo, mapping] of Object.entries(series_map)) {
        if (series_id && mapping.series_id == series_id) {
            return [codigo_mareografo, mapping.series_id, mapping.estacion_id]
        }
        if (estacion_id && mapping.estacion_id == estacion_id) {
            return [codigo_mareografo, mapping.series_id, mapping.estacion_id]
        }
    }
    throw new Error("No se encontró código de mareógrafo para series_id=" + series_id)
}

type LecturaMareografo = {
    intervalo: string // "2026-12-01T21:30:00",
    fechaHora?: string // "2026-12-01T21:30:00",
    altura?: number // 0.4673809,
    prediccion?: number // 0.62
}

function parseLectura(lectura: LecturaMareografo, series_id?: number): ObservacionDict | null {
    if (!lectura.fechaHora || lectura.altura == null) {
        return null
    }
    const timestart = new Date(`${lectura.fechaHora}-03:00`);
    return {
        timestart: timestart,
        timeend: timestart,
        valor: lectura.altura,
        series_id: series_id
    }
}

export class Client {

    static _get_is_multiseries = true

    async getOne(
        filter: {
            estacion_id?: number,
            series_id?: number
        }): Promise<ObservacionDict[]> {
        const [codigo_mareografo, series_id, estacion_id] = getCodigoMareografo(filter.series_id, filter.estacion_id)
        const result = await getAlturas(codigo_mareografo)
        return result.serie.map((l: LecturaMareografo) => parseLectura(l, series_id)).filter((o: ObservacionDict | null) => o)
    }

    async get(
        filter: {
            estacion_id?: number | number[],
            series_id?: number | number[]
        } = {}): Promise<ObservacionDict[]> {
        const results: ObservacionDict[] = []
        if (filter.series_id) {
            if (Array.isArray(filter.series_id)) {
                for (const series_id of filter.series_id) {
                    try {
                        const obs = await this.getOne({ series_id: series_id })
                        results.push(...obs)
                    } catch(e) {
                        console.error(e)
                    }
                }
            } else {
                const obs = await this.getOne({ series_id: filter.series_id })
                results.push(...obs)
            }
        } else if (filter.estacion_id) {
            if (Array.isArray(filter.estacion_id)) {
                for (const estacion_id of filter.estacion_id) {
                    try {
                        const obs = await this.getOne({ estacion_id: estacion_id })
                        results.push(...obs)
                    } catch(e) {
                        console.error(e)
                    }

                }
            } else {
                const obs = await this.getOne({ estacion_id: filter.estacion_id })
                results.push(...obs)
            }
        } else {
            try {
                for (const [codigo, mapping] of Object.entries(series_map)) {
                    const obs = await this.getOne({ series_id: mapping.series_id })
                    results.push(...obs)
                }
            } catch(e) {
                console.error(e)
            }
        }
        return results
    }

    async update(
        filter: {
            estacion_id?: number | number[],
            series_id?: number | number[]
        } = {}): Promise<ObservacionDict[]> {
        const obs = new observaciones(await this.get(filter))
        return obs.create()
    }

    async updateOne(
        filter: {
            estacion_id?: number,
            series_id?: number
        }): Promise<ObservacionDict[]> {
        const obs = new observaciones(await this.getOne(filter))
        return obs.create()
    }

    async getSeries(
        filter: {
            series_id?: number,
            estacion_id?: number
        } = {}
    ): Promise<SerieDict[]> {
        const series: SerieDict[] = [];
        for (const [key, mapping] of Object.entries(series_map)) {
            series.push({
                tipo: "puntual",
                id: mapping.series_id,
                estacion: { id: mapping.estacion_id },
                var: { id: 2 },
                procedimiento: { id: 1 }
            })
        }
        return series
    }
}