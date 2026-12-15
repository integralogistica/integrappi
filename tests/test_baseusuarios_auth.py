import asyncio
import re
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import jwt
from bson import ObjectId

from rutas import baseusuarios
from Funciones.claves import crear_hash, verificar_clave, es_hash


def _matchea_correo(regex, correo_doc):
    """Emula $regex ^...$ con $options i (el backend manda re.escape)."""
    if regex.startswith("^") and regex.endswith("$"):
        return re.fullmatch(regex[1:-1], str(correo_doc), flags=re.IGNORECASE) is not None
    return re.search(regex, str(correo_doc), flags=re.IGNORECASE) is not None


class FakeCollection:
    """Falso MongoCollection que responde queries por usuario, correo e _id."""

    def __init__(self, documents):
        self.documents = documents if isinstance(documents, list) else [documents]

    def find_one(self, query, *args, **kwargs):
        for doc in self.documents:
            if "usuario" in query and query["usuario"] == doc["usuario"]:
                return doc
            if "_id" in query and query["_id"] == doc["_id"]:
                return doc
            if "correo" in query:
                if _matchea_correo(query["correo"].get("$regex", ""), doc.get("correo") or ""):
                    return doc
        return None

    def find(self, query, *args, **kwargs):
        resultado = []
        for doc in self.documents:
            if "correo" in query:
                if _matchea_correo(query["correo"].get("$regex", ""), doc.get("correo") or ""):
                    resultado.append(doc)
        return IteradorFake(resultado)


class IteradorFake:
    def __init__(self, items):
        self.items = items

    def limit(self, n):
        return self

    def sort(self, *args, **kwargs):
        return self

    def __iter__(self):
        return iter(self.items)


class ClavesTests(unittest.TestCase):
    def test_roundtrip_crear_y_verificar(self):
        h = crear_hash("Secreto123")
        self.assertTrue(es_hash(h))
        self.assertTrue(verificar_clave("Secreto123", h))
        self.assertFalse(verificar_clave("OtraClave", h))

    def test_verificar_clave_clara_legacy(self):
        # Pre-migración: clave guardada en claro.
        self.assertTrue(verificar_clave("clave-prueba", "clave-prueba"))
        # Hack legacy: acepta la clave en MAYÚSCULAS.
        self.assertTrue(verificar_clave("CLAVE-PRUEBA", "clave-prueba"))
        # Y en minúsculas (claves guardadas en mayúsculas).
        self.assertTrue(verificar_clave("clave-prueba", "CLAVE-PRUEBA"))
        self.assertFalse(verificar_clave("mala", "clave-prueba"))

    def test_verificar_hash_case_insensitive(self):
        h = crear_hash("CLAVE-GUARDADA")
        self.assertTrue(verificar_clave("clave-guardada", h))
        self.assertTrue(verificar_clave("Clave-Guardada", h))

    def test_crear_hash_rechaza_invalidas(self):
        with self.assertRaises(ValueError):
            crear_hash("   ")
        with self.assertRaises(ValueError):
            crear_hash("x" * 100)


class BaseUsuariosAuthTests(unittest.TestCase):
    def setUp(self):
        self.user = {
            "_id": ObjectId(),
            "nombre": "Administrador",
            "email": "admin@example.com",
            "correo": "admin@example.com",
            "tenedor": "1",
            "telefono": "1",
            "celular": "1",
            "regional": "CENTRO",
            "clientes": ["KABI"],
            "usuario": "ADMIN_TEST",
            "clave": "clave-prueba",
            "perfil": "ADMIN",
            "activo": True,
        }

    def test_autentica_por_correo_con_clave_clara(self):
        with patch.object(baseusuarios, "coleccion_usuarios", FakeCollection(self.user)):
            encontrado = baseusuarios._buscar_baseusuario_activo("admin@example.com", "clave-prueba")
        self.assertEqual(encontrado["_id"], self.user["_id"])

    def test_autentica_por_correo_con_clave_hasheada(self):
        user = dict(self.user)
        user["clave"] = crear_hash("clave-prueba")
        with patch.object(baseusuarios, "coleccion_usuarios", FakeCollection(user)):
            encontrado = baseusuarios._buscar_baseusuario_activo("ADMIN@EXAMPLE.COM", "clave-prueba")
        self.assertEqual(encontrado["_id"], user["_id"])

    def test_clave_hasheada_rechaza_clave_incorrecta(self):
        user = dict(self.user)
        user["clave"] = crear_hash("clave-prueba")
        with patch.object(baseusuarios, "coleccion_usuarios", FakeCollection(user)):
            encontrado = baseusuarios._buscar_baseusuario_activo("admin@example.com", "incorrecta")
        self.assertIsNone(encontrado)

    def test_usuario_sin_arroba_no_autentica(self):
        # Login estricto por correo: sin @ no busca nada.
        with patch.object(baseusuarios, "coleccion_usuarios", FakeCollection(self.user)):
            encontrado = baseusuarios._buscar_baseusuario_activo("ADMIN_TEST", "clave-prueba")
        self.assertIsNone(encontrado)

    def test_detalle_login_distingue_los_casos(self):
        """(2026-10-16) El login de la Torre de Control avisa QUÉ falló
        (pedido del usuario): sin arroba / cuenta inexistente / clave mala."""
        with patch.object(baseusuarios, "coleccion_usuarios", FakeCollection(self.user)):
            self.assertIn("CORREO", baseusuarios._detalle_login_invalido("ADMIN_TEST"))
            self.assertIn("No existe una cuenta", baseusuarios._detalle_login_invalido("nadie@example.com"))
            self.assertIn("contraseña NO", baseusuarios._detalle_login_invalido("admin@example.com"))

    def test_token_identifica_fuente_y_perfil(self):
        token = baseusuarios._crear_token_baseusuario(self.user)
        payload = jwt.decode(
            token,
            baseusuarios.BASEUSUARIOS_JWT_SECRET,
            algorithms=[baseusuarios.BASEUSUARIOS_JWT_ALGORITHM],
        )
        self.assertEqual(payload["auth_source"], "baseusuarios")
        self.assertEqual(payload["perfil"], "ADMIN")
        self.assertEqual(payload["sub"], str(self.user["_id"]))

    def test_dependencia_recupera_usuario_activo(self):
        token = baseusuarios._crear_token_baseusuario(self.user)
        with patch.object(baseusuarios, "coleccion_usuarios", FakeCollection(self.user)):
            actual = asyncio.run(baseusuarios.obtener_baseusuario_actual(token))
        self.assertEqual(actual["usuario"], "ADMIN_TEST")
        self.assertEqual(actual["perfil"], "ADMIN")


class FakeRecuperacion(FakeCollection):
    """Extiende el fake con update_one ($set/$inc/$unset) para los helpers
    de recuperación de contraseña."""

    def update_one(self, filtro, cambio):
        for doc in self.documents:
            if doc.get("_id") == filtro.get("_id"):
                if "$set" in cambio:
                    doc.update(cambio["$set"])
                if "$inc" in cambio:
                    for k, v in cambio["$inc"].items():
                        doc[k] = (doc.get(k) or 0) + v
                if "$unset" in cambio:
                    for k in cambio["$unset"]:
                        doc.pop(k, None)


class RecuperacionClaveTests(unittest.TestCase):
    """(2026-12-11) Endurecimiento: código de 6 dígitos SOLO como hash bcrypt,
    expiración 15 min, 5 intentos, cooldown de re-emisión y muerte del campo
    legacy en claro (`recovery_code`)."""

    def setUp(self):
        self.doc = {"_id": ObjectId(), "usuario": "ADMIN_TEST",
                    "correo": "admin@example.com", "perfil": "ADMIN"}

    def _emitir(self, doc):
        with patch.object(baseusuarios, "coleccion_usuarios", FakeRecuperacion(doc)):
            return baseusuarios._emitir_codigo_recuperacion(doc)

    def _validar(self, doc, codigo):
        with patch.object(baseusuarios, "coleccion_usuarios", FakeRecuperacion(doc)):
            return baseusuarios._codigo_recuperacion_valido(doc, codigo)

    def test_codigo_seis_digitos_y_valida_roundtrip(self):
        codigo = self._emitir(self.doc)
        self.assertIsNotNone(codigo)
        self.assertTrue(codigo.isdigit())
        self.assertEqual(len(codigo), 6)
        # En BD NO queda el código en claro: solo su hash.
        self.assertNotEqual(self.doc.get("recovery_code_hash"), codigo)
        self.assertTrue(es_hash(self.doc.get("recovery_code_hash", "")))
        self.assertNotIn("recovery_code", self.doc)
        self.assertTrue(self._validar(self.doc, codigo))

    def test_codigo_erroneo_consume_intentos_y_muere(self):
        self._emitir(self.doc)
        for _ in range(baseusuarios.RECUPERACION_MAX_INTENTOS):
            self.assertFalse(self._validar(self.doc, "000000"))
        # Presupuesto agotado: incluso el código CORRECTO ya no valida.
        self.assertEqual(self.doc["recovery_intentos"], baseusuarios.RECUPERACION_MAX_INTENTOS)

    def test_codigo_expirado_no_valida(self):
        codigo = self._emitir(self.doc)
        self.doc["recovery_expira"] = datetime.now(timezone.utc) - timedelta(minutes=1)
        # Expirado: el código CORRECTO tampoco valida (y ni consume intentos).
        self.assertFalse(self._validar(self.doc, codigo))
        self.assertEqual(self.doc.get("recovery_intentos", 0), 0)

    def test_cooldown_bloquea_reemision(self):
        self.assertIsNotNone(self._emitir(self.doc))
        # Segunda emisión inmediata: None (no repone el presupuesto de intentos).
        self.assertIsNone(self._emitir(self.doc))

    def test_codigo_legacy_en_claro_ya_no_valida(self):
        """Docs con el campo viejo `recovery_code` EN CLARO quedan
        automáticamente inválidos: solo se consulta el hash."""
        self.doc["recovery_code"] = "1234"
        self.assertFalse(self._validar(self.doc, "1234"))

    def test_codigo_corto_de_4_digitos_imposible(self):
        """El espacio de códigos ya no es 9.000 (4 dígitos) sino 1.000.000,
        generado con `secrets` (no `random`)."""
        for _ in range(20):
            self.assertEqual(len(self._emitir(self.doc) or ""), 6)
            self.doc.pop("recovery_solicitado_en", None)  # saltar cooldown


class FakeColeccionCorreos(FakeCollection):
    """Extiende el fake para queries de unicidad de correo con `_id: {$ne}`."""

    def find_one(self, query, *args, **kwargs):
        for doc in self.documents:
            if "correo" in query and _matchea_correo(
                query["correo"].get("$regex", ""), doc.get("correo") or ""
            ):
                ne = query.get("_id", {}).get("$ne")
                if ne is None or doc["_id"] != ne:
                    return doc
        return None


class CorreoUnicoTests(unittest.TestCase):
    """(2026-12-15) El login es por correo: dos cuentas con el mismo correo
    hacen el login ambiguo. `_requerir_correo_unico` lo bloquea (case-
    insensitive, igual que el login), permitiendo el correo vacío."""

    def setUp(self):
        self.existente = {
            "_id": ObjectId(),
            "usuario": "EXISTENTE",
            "correo": "EXISTENTE@EXAMPLE.COM",
            "perfil": "OPERATIVO",
        }

    def _check(self, correo, excluir_id=None):
        with patch.object(baseusuarios, "coleccion_usuarios", FakeColeccionCorreos(self.existente)):
            baseusuarios._requerir_correo_unico(correo, excluir_id=excluir_id)

    def test_correo_identico_rechazado(self):
        with self.assertRaises(Exception) as ctx:
            self._check("existente@example.com")
        self.assertEqual(ctx.exception.status_code, 400)

    def test_correo_con_otro_casing_rechazado(self):
        # El login compara case-insensitive: la unicidad también.
        with self.assertRaises(Exception):
            self._check("  Existente@Example.com  ")

    def test_correo_nuevo_pasa(self):
        self._check("nuevo@example.com")  # no lanza

    def test_correo_propio_pasa_con_excluir(self):
        # Editar un usuario sin cambiar su correo no debe bloquearse.
        self._check("existente@example.com", excluir_id=self.existente["_id"])

    def test_correo_vacio_no_se_valida(self):
        self._check(None)
        self._check("   ")


if __name__ == "__main__":
    unittest.main()
