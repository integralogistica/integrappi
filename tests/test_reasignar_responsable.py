"""
Tests de REASIGNAR RESPONSABLE por Seguridad/Admin (2026-12-21): entregar la
ficha de una placa EXISTENTE a otra cuenta cuando el tenedor dueño ya no
puede operarla (fallecimiento — caso real QJY400 —, venta, herencia). No
cambia el estado del vehículo ni sus documentos: queda en auditoría con el
correo viejo → nuevo + motivo (acción `responsable_reasignado`).
"""
import sys
import types
import unittest
from contextlib import ExitStack
from unittest.mock import patch

from bson import ObjectId
from fastapi.testclient import TestClient

# Stub de BD (patrón del repo): correr standalone sin Atlas.
if "bd.bd_cliente" not in sys.modules:
    _stub = types.ModuleType("bd.bd_cliente")

    class _BDFake(dict):
        def __getitem__(self, clave):
            from unittest.mock import MagicMock
            return self.setdefault(clave, MagicMock())

    _stub.bd_cliente = _BDFake()
    sys.modules["bd.bd_cliente"] = _stub

from rutas import vehiculos


class FakeColeccion:
    """Igualdad, $ne, $or, $regex + update_one/update_many con $set."""

    def __init__(self, documentos=None):
        self.documents = list(documentos or [])

    def find_one(self, query=None, *a, **k):
        if query is None:
            return self.documents[0] if self.documents else None
        for d in self.documents:
            if self._match(d, query):
                return d
        return None

    @classmethod
    def _match(cls, doc, query):
        for k, v in query.items():
            if k == "$or":
                if not any(cls._match(doc, sub) for sub in v):
                    return False
                continue
            if isinstance(v, dict):
                import re as _re
                valor = doc.get(k)
                if "$regex" in v:
                    flags = _re.IGNORECASE if "i" in v.get("$options", "") else 0
                    if not _re.match(v["$regex"], str(valor or ""), flags):
                        return False
                elif "$ne" in v:
                    if valor == v["$ne"]:
                        return False
                else:
                    return False
            elif doc.get(k) != v:
                return False
        return True

    def _aplicar_set(self, filtro, cambio):
        for d in self.documents:
            if self._match(d, filtro):
                for k, v in cambio.get("$set", {}).items():
                    if "." in k:
                        raiz, hijo = k.split(".", 1)
                        d.setdefault(raiz, {})[hijo] = v
                    else:
                        d[k] = v

    def insert_one(self, doc):
        doc = dict(doc)
        doc.setdefault("_id", ObjectId())
        self.documents.append(doc)

        class R:
            inserted_id = doc["_id"]
        return R()

    def update_one(self, filtro, cambio):
        self._aplicar_set(filtro, cambio)

    def update_many(self, filtro, cambio):
        self._aplicar_set(filtro, cambio)

    def count_documents(self, query=None):
        return len([d for d in self.documents if self._match(d, query or {})])


def _cliente():
    from fastapi import FastAPI
    app = FastAPI()
    app.include_router(vehiculos.ruta_vehiculos)
    return TestClient(app, raise_server_exceptions=False)


PLACA = "QJY400"
ID_VIEJO, ID_NUEVO = ObjectId(), ObjectId()
CORREO_VIEJO, CORREO_NUEVO = "tenedor.viejo@correo.com", "tenedor.nuevo@correo.com"

CUENTA_SEGURIDAD = {"_id": ObjectId(), "usuario": "DIANA SEGURIDAD",
                    "nombre": "Diana Seguridad", "perfil": "SEGURIDAD"}
CUENTA_PADRINO = {"_id": ObjectId(), "usuario": "PADRINO JUAN",
                  "nombre": "Padrino Juan", "perfil": "PADRINO"}
CUENTA_OPERATIVO = {"_id": ObjectId(), "usuario": "PEDRO OP",
                    "nombre": "Pedro Op", "perfil": "OPERATIVO"}


def _cuenta(_id, correo, perfil="TENEDOR", activo=True):
    return {"_id": _id, "correo": correo, "nombre": "Nombre " + correo,
            "perfil": perfil, "activo": activo, "cedula": "999"}


def _vehiculo(estado="aprobado", responsable=str(ID_VIEJO)):
    return {
        "placa": PLACA, "estadoIntegra": estado, "idUsuario": responsable,
        "idConductor": None, "idConductor2": None,
        "condNombres": "ANA", "condCedulaCiudadania": "111",
        "condCorreo": "ana@correo.com",
        "historialCambios": [], "auditoriaVehiculo": [],
    }


class ReasignarResponsableTests(unittest.TestCase):

    def _llamar(self, id_usuario=str(ID_NUEVO), actor="Diana Seguridad", via="seguridad",
                motivo=None, placa=PLACA, vehiculo=None, cuentas=None,
                extra_vehiculos=None, baseusuarios=None):
        """Parcha las colecciones y llama el endpoint. Devuelve (respuesta,
        vehiculo, [auditorias], [avisos], coleccion_cuentas)."""
        docs = [vehiculo if vehiculo is not None else _vehiculo()] + list(extra_vehiculos or [])
        cuentas = FakeColeccion(list(cuentas if cuentas is not None else [
            _cuenta(ID_VIEJO, CORREO_VIEJO),
            _cuenta(ID_NUEVO, CORREO_NUEVO),
        ]))
        auditoria, aviso = [], []
        with ExitStack() as stack:
            for p in [
                patch.object(vehiculos, "coleccion_vehiculos", FakeColeccion(docs)),
                patch.object(vehiculos, "coleccion_conductores_cuenta", cuentas),
                patch.object(vehiculos, "coleccion_baseusuarios",
                             baseusuarios if baseusuarios is not None
                             else FakeColeccion([CUENTA_SEGURIDAD])),
                patch.object(vehiculos, "_registrar_auditoria",
                             side_effect=lambda *a, **k: auditoria.append((a, k))),
                patch.object(vehiculos, "_avisar_reasignacion_responsable",
                             side_effect=lambda *a, **k: aviso.append(a)),
            ]:
                stack.enter_context(p)
            data = {"id_usuario": id_usuario, "editado_por": actor, "via": via}
            if motivo is not None:
                data["motivo"] = motivo
            r = _cliente().put(f"/vehiculos/reasignar-responsable/{placa}", data=data)
        return r, docs[0], auditoria, aviso, cuentas

    # ── Caso feliz ──────────────────────────────────────────────────────────

    def test_reasigna_y_deja_trazabilidad(self):
        r, veh, auditoria, aviso, _ = self._llamar(
            motivo="fallecimiento del tenedor, entrega a la familia")
        self.assertEqual(r.status_code, 200)
        self.assertEqual(veh["idUsuario"], str(ID_NUEVO))
        self.assertIn(CORREO_VIEJO, r.json()["message"])
        self.assertIn(CORREO_NUEVO, r.json()["message"])
        self.assertEqual(r.json()["correo_anterior"], CORREO_VIEJO)
        self.assertEqual(r.json()["correo"], CORREO_NUEVO)
        # Auditoría con el detalle viejo → nuevo + motivo.
        args, kwargs = auditoria[0]
        self.assertEqual(args[0], PLACA)
        self.assertEqual(args[1], "responsable_reasignado")
        detalle = kwargs.get("detalle") or (args[3] if len(args) > 3 else "")
        self.assertIn(CORREO_VIEJO, detalle)
        self.assertIn(CORREO_NUEVO, detalle)
        self.assertIn("fallecimiento del tenedor", detalle)
        # Aviso por correo al NUEVO responsable (fire-and-forget).
        self.assertEqual(aviso[0][0], CORREO_NUEVO)

    def test_mantiene_estado_y_datos(self):
        """Reasignar la cuenta NO es una edición de datos (misma decisión que
        corregir-placa): el aprobado sigue aprobado, sin historialCambios ni
        re-revisión — los datos del nuevo tenedor se actualizan aparte."""
        r, veh, auditoria, _, _ = self._llamar()
        self.assertEqual(r.status_code, 200)
        self.assertEqual(veh["estadoIntegra"], "aprobado")
        self.assertEqual(veh["historialCambios"], [])
        self.assertEqual(len(auditoria), 1)

    def test_placa_minusculas_se_normalizan(self):
        r, veh, _, _, _ = self._llamar(placa=PLACA.lower())
        self.assertEqual(r.status_code, 200)
        self.assertEqual(veh["idUsuario"], str(ID_NUEVO))

    # ── Idempotencia ─────────────────────────────────────────────────────────

    def test_mismo_responsable_es_idempotente(self):
        r, veh, auditoria, aviso, _ = self._llamar(id_usuario=str(ID_VIEJO))
        self.assertEqual(r.status_code, 200)
        self.assertIn("ya estaba", r.json()["message"])
        self.assertEqual(veh["idUsuario"], str(ID_VIEJO))
        self.assertEqual(auditoria, [])   # nada que auditar
        self.assertEqual(aviso, [])      # ni correo que enviar

    # ── Validaciones 404/409/403 ─────────────────────────────────────────────

    def test_404_vehiculo_inexistente(self):
        r, _, _, _, _ = self._llamar(placa="NADIE00")
        self.assertEqual(r.status_code, 404)

    def test_404_cuenta_inexistente(self):
        r, _, _, _, _ = self._llamar(id_usuario=str(ObjectId()))
        self.assertEqual(r.status_code, 404)
        self.assertIn("Cuenta", r.json()["detail"])

    def test_409_cuenta_desactivada(self):
        r, _, _, _, _ = self._llamar(cuentas=[
            _cuenta(ID_VIEJO, CORREO_VIEJO),
            _cuenta(ID_NUEVO, CORREO_NUEVO, activo=False),
        ])
        self.assertEqual(r.status_code, 409)
        self.assertIn("desactivada", r.json()["detail"])

    def test_rechazado_es_candado(self):
        r, veh, _, _, _ = self._llamar(vehiculo=_vehiculo(estado="rechazado"))
        self.assertEqual(r.status_code, 403)
        self.assertEqual(veh["idUsuario"], str(ID_VIEJO))

    # ── Guards de perfil ─────────────────────────────────────────────────────

    def test_guards_de_perfil(self):
        # Sin via=seguridad → 403 siempre.
        self.assertEqual(self._llamar(via="conductor")[0].status_code, 403)
        # PADRINO → 403.
        r, _, _, _, _ = self._llamar(actor="Padrino Juan",
                                     baseusuarios=FakeColeccion([CUENTA_PADRINO]))
        self.assertEqual(r.status_code, 403)
        # Un perfil de operación (p. ej. OPERATIVO) tampoco puede.
        r, _, _, _, _ = self._llamar(actor="Pedro Op",
                                     baseusuarios=FakeColeccion([CUENTA_OPERATIVO]))
        self.assertEqual(r.status_code, 403)
        # Actor que no resuelve en baseusuarios pasa (identidad declarada).
        r, _, _, _, _ = self._llamar(actor="Alguien Random")
        self.assertEqual(r.status_code, 200)

    # ── Promoción CONDUCTOR → TENEDOR ─────────────────────────────────────────

    def test_promueve_conductor_dueno_de_otra_ficha(self):
        """Misma regla de /crear y asignar-responsable: el CONDUCTOR dueño de
        otra ficha ya es tenedor de facto → queda TENEDOR al recibir la placa."""
        otra_ficha = _vehiculo(estado="aprobado", responsable=str(ID_NUEVO))
        otra_ficha["placa"] = "OTRA001"
        cuentas = [_cuenta(ID_VIEJO, CORREO_VIEJO),
                   _cuenta(ID_NUEVO, CORREO_NUEVO, perfil="CONDUCTOR")]
        r, veh, _, _, cuentas = self._llamar(
            cuentas=cuentas, extra_vehiculos=[otra_ficha])
        self.assertEqual(r.status_code, 200)
        self.assertEqual(
            cuentas.find_one({"_id": ID_NUEVO})["perfil"], "TENEDOR")

    def test_conductor_sin_fichas_no_se_promueve(self):
        cuentas = [_cuenta(ID_VIEJO, CORREO_VIEJO),
                   _cuenta(ID_NUEVO, CORREO_NUEVO, perfil="CONDUCTOR")]
        r, veh, _, _, cuentas = self._llamar(cuentas=cuentas)
        self.assertEqual(r.status_code, 200)
        self.assertEqual(
            cuentas.find_one({"_id": ID_NUEVO})["perfil"], "CONDUCTOR")

    # ── Responsable anterior sin placas ──────────────────────────────────────

    def test_anterior_sin_placas_true(self):
        """El tenedor fallecido ya no tiene ninguna placa ligada: la respuesta
        lo dice para que Seguridad lo desactive desde «Cuentas sin vehículo»."""
        r, veh, _, _, _ = self._llamar()
        self.assertTrue(r.json()["anterior_sin_placas"])

    def test_anterior_sin_placas_false_si_conserva_otras(self):
        otra = _vehiculo(estado="aprobado", responsable=str(ID_VIEJO))
        otra["placa"] = "OTRA002"
        r, _, _, _, _ = self._llamar(extra_vehiculos=[otra])
        self.assertFalse(r.json()["anterior_sin_placas"])

    def test_correo_anterior_falla_al_id_si_no_hay_cuenta(self):
        """Cuenta legacy borrada/sin resolver: el correo anterior cae al id —
        la auditoría nunca pierde la trazabilidad."""
        cuentas = [_cuenta(ID_NUEVO, CORREO_NUEVO)]
        r, _, auditoria, _, _ = self._llamar(cuentas=cuentas)
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.json()["correo_anterior"], str(ID_VIEJO))
        detalle = auditoria[0][1].get("detalle") or (auditoria[0][0][3]
                                                      if len(auditoria[0][0]) > 3 else "")
        self.assertIn(str(ID_VIEJO), detalle)


if __name__ == "__main__":
    unittest.main()