"use strict";
var __awaiter = (this && this.__awaiter) || function (thisArg, _arguments, P, generator) {
    function adopt(value) { return value instanceof P ? value : new P(function (resolve) { resolve(value); }); }
    return new (P || (P = Promise))(function (resolve, reject) {
        function fulfilled(value) { try { step(generator.next(value)); } catch (e) { reject(e); } }
        function rejected(value) { try { step(generator["throw"](value)); } catch (e) { reject(e); } }
        function step(result) { result.done ? resolve(result.value) : adopt(result.value).then(fulfilled, rejected); }
        step((generator = generator.apply(thisArg, _arguments || [])).next());
    });
};
var __importDefault = (this && this.__importDefault) || function (mod) {
    return (mod && mod.__esModule) ? mod : { "default": mod };
};
Object.defineProperty(exports, "__esModule", { value: true });
exports.Client = void 0;
const axios_1 = __importDefault(require("axios"));
const CRUD_1 = require("../CRUD");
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
};
function getAlturas(codigo_mareografo) {
    return __awaiter(this, void 0, void 0, function* () {
        const url = `https://api.shn.gob.ar/altura-mareas/estaciones/${codigo_mareografo}/alturas`;
        console.debug("GET " + url);
        const response = yield axios_1.default.get(url, {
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
    });
}
function getCodigoMareografo(series_id, estacion_id) {
    if (!series_id && !estacion_id) {
        throw new Error("Missing series_id or estacion_id");
    }
    for (const [codigo_mareografo, mapping] of Object.entries(series_map)) {
        if (series_id && mapping.series_id == series_id) {
            return [codigo_mareografo, mapping.series_id, mapping.estacion_id];
        }
        if (estacion_id && mapping.estacion_id == estacion_id) {
            return [codigo_mareografo, mapping.series_id, mapping.estacion_id];
        }
    }
    throw new Error("No se encontró código de mareógrafo para series_id=" + series_id);
}
function parseLectura(lectura, series_id) {
    if (!lectura.fechaHora || lectura.altura == null) {
        return null;
    }
    const timestart = new Date(`${lectura.fechaHora}-03:00`);
    return {
        timestart: timestart,
        timeend: timestart,
        valor: lectura.altura,
        series_id: series_id
    };
}
class Client {
    getOne(filter) {
        return __awaiter(this, void 0, void 0, function* () {
            const [codigo_mareografo, series_id, estacion_id] = getCodigoMareografo(filter.series_id, filter.estacion_id);
            const result = yield getAlturas(codigo_mareografo);
            return result.serie.map((l) => parseLectura(l, series_id)).filter((o) => o);
        });
    }
    get(filter = {}) {
        return __awaiter(this, void 0, void 0, function* () {
            const results = [];
            if (filter.series_id) {
                if (Array.isArray(filter.series_id)) {
                    for (const series_id of filter.series_id) {
                        try {
                            const obs = yield this.getOne({ series_id: series_id });
                            results.push(...obs);
                        }
                        catch (e) {
                            console.error(e);
                        }
                    }
                }
                else {
                    const obs = yield this.getOne({ series_id: filter.series_id });
                    results.push(...obs);
                }
            }
            else if (filter.estacion_id) {
                if (Array.isArray(filter.estacion_id)) {
                    for (const estacion_id of filter.estacion_id) {
                        try {
                            const obs = yield this.getOne({ estacion_id: estacion_id });
                            results.push(...obs);
                        }
                        catch (e) {
                            console.error(e);
                        }
                    }
                }
                else {
                    const obs = yield this.getOne({ estacion_id: filter.estacion_id });
                    results.push(...obs);
                }
            }
            else {
                try {
                    for (const [codigo, mapping] of Object.entries(series_map)) {
                        const obs = yield this.getOne({ series_id: mapping.series_id });
                        results.push(...obs);
                    }
                }
                catch (e) {
                    console.error(e);
                }
            }
            return results;
        });
    }
    update(filter = {}) {
        return __awaiter(this, void 0, void 0, function* () {
            const obs = new CRUD_1.observaciones(yield this.get(filter));
            return obs.create();
        });
    }
    updateOne(filter) {
        return __awaiter(this, void 0, void 0, function* () {
            const obs = new CRUD_1.observaciones(yield this.getOne(filter));
            return obs.create();
        });
    }
    getSeries(filter = {}) {
        return __awaiter(this, void 0, void 0, function* () {
            const series = [];
            for (const [key, mapping] of Object.entries(series_map)) {
                series.push({
                    tipo: "puntual",
                    id: mapping.series_id,
                    estacion: { id: mapping.estacion_id },
                    var: { id: 2 },
                    procedimiento: { id: 1 }
                });
            }
            return series;
        });
    }
}
Client._get_is_multiseries = true;
exports.Client = Client;
