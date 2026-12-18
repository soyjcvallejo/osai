"""Reglas conservadoras de separación, sin servidores ni modelo real."""
import unittest
from dataclasses import replace
import test_ingress
from agrupacion import Agrupador
main = test_ingress.main

class PruebasCompatibilidad(unittest.TestCase):
    def setUp(self):
        self.evento = main.Evento("evento", "message.received", "whatsapp", "incoming",
                                 "consulta", "chat", "persona", None, None, False)

    def test_separa_conversacion_actor_plataforma_y_ordenes(self):
        for cambio in ({"conversation_id": "otro"}, {"identidad": "otra"},
                       {"plataforma": "instagram"}, {"text": "chatear con humano"},
                       {"text": "chatear con OSai"}, {"tipo": "comment.received"},
                       {"standby": True}, {"text": None}, {"direccion": "outgoing"}):
            with self.subTest(cambio=cambio):
                self.assertFalse(Agrupador.compatible(self.evento, replace(self.evento, **cambio)))

    def test_no_mezcla_citas_o_adjuntos_no_modelados(self):
        def normalizar(**extra):
            return main._normalize({"type": "message.received", "data": {"object": {
                "id": "mensaje", "platform": "whatsapp", "direction": "incoming",
                "message": "consulta", "conversationId": "chat", "senderId": "persona", **extra}}},
                {"webhook-id": "evento"})
        sin_contexto = normalizar()
        citado = normalizar(replyTo={"messageId": "mensaje-anterior"})
        adjunto = normalizar(attachments=[{"type": "image", "id": "imagen"}])
        self.assertFalse(Agrupador.compatible(sin_contexto, citado))
        self.assertFalse(Agrupador.compatible(sin_contexto, adjunto))

    def test_texto_v2_con_indicadores_inactivos_sigue_siendo_agrupable(self):
        # Campos documentados de Message en OpenAPI v2: false no implica una
        # edición/borrado/historia ni aporta un contexto que mezclar.
        objeto = {"id": "mensaje", "accountId": "cuenta", "platform": "whatsapp",
                  "direction": "incoming", "message": "Necesito una central",
                  "conversationId": "chat", "senderId": "persona", "sentVia": None,
                  "isEdited": False, "isDeleted": False, "isStoryMention": False,
                  "noRenderableContent": False, "editCount": 0,
                  "attachments": [], "reactions": [], "metadata": {}}
        evento = main._normalize({"type": "message.received", "apiVersion": 2,
                                  "data": {"object": objeto}}, {"webhook-id": "evt-normal"})
        self.assertIsNone(evento.contexto_agrupacion)
        self.assertTrue(Agrupador.compatible(evento, evento))

    def test_contexto_activo_o_desconocido_no_se_descarta(self):
        for contexto in ({"isEdited": True}, {"isDeleted": True},
                         {"isStoryMention": True}, {"noRenderableContent": True},
                         {"editCount": 1}, {"isEdited": "false"},
                         {"indicador_futuro": False}):
            with self.subTest(contexto=contexto):
                evento = main._normalize({"type": "message.received", "data": {"object": {
                    "id": "mensaje", "platform": "whatsapp", "direction": "incoming",
                    "message": "consulta", "conversationId": "chat", "senderId": "persona",
                    **contexto}}}, {"webhook-id": "evento"})
                self.assertIsNotNone(evento.contexto_agrupacion)
                self.assertFalse(Agrupador.compatible(evento, evento))

    def test_sentat_del_caso_real_no_impide_agrupar_textos(self):
        import json
        from pathlib import Path
        fixture = json.loads((Path(__file__).parent / "fixtures" /
                              "zernio-v2-textos-sentat.json").read_text())
        eventos = [main._normalize(e["webhook"], {"webhook-id": e["webhook"]["id"]})
                   for e in fixture["entradas"]]
        for evento in eventos:
            with self.subTest(event_id=evento.event_id):
                self.assertIsNone(evento.contexto_agrupacion)
        self.assertTrue(Agrupador.compatible(eventos[0], eventos[1]))

    def test_sentat_no_oculta_citas_adjuntos_o_contexto_desconocido(self):
        import copy
        import json
        from pathlib import Path
        fixture = json.loads((Path(__file__).parent / "fixtures" /
                              "zernio-v2-textos-sentat.json").read_text())
        for extra in ({"replyTo": {"messageId": "citado"}},
                      {"attachments": [{"type": "image", "id": "imagen"}]},
                      {"campo_futuro": False}, {"isEdited": True}):
            with self.subTest(extra=extra):
                payload = copy.deepcopy(fixture["entradas"][0]["webhook"])
                payload["data"]["object"].update(extra)
                evento = main._normalize(payload, {"webhook-id": payload["id"]})
                self.assertIsNotNone(evento.contexto_agrupacion)
                self.assertFalse(Agrupador.compatible(evento, evento))
