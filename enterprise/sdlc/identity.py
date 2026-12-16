"""Provision the two OIDC applications in the pinned authentik image."""
import json
import time
from pathlib import Path
from uuid import UUID

from django.db import transaction
from authentik.core.auth import InbuiltBackend
from authentik.core.models import Application, Group, User
from authentik.crypto.models import CertificateKeyPair
from authentik.flows.models import Flow
from authentik.policies.models import PolicyBinding
from authentik.stages.password.models import PasswordDevice
from authentik.providers.oauth2.models import (
    GrantType, OAuth2Provider, ScopeMapping, SubModes,
)

root = Path("/enroll")
cfg = json.loads((root / "clients.json").read_text())
ready = root / "ready"
scopes = [f"goauthentik.io/providers/oauth2/scope-{s}"
          for s in ("openid", "email", "profile")]
authorize = "default-provider-authorization-implicit-consent"
invalidate = "default-provider-invalidation-flow"


def defaults():
    """Wait for the worker's system blueprints to commit."""
    for _ in range(120):
        key = CertificateKeyPair.objects.filter(
            name="authentik Self-signed Certificate"
        ).first()
        if (key and Flow.objects.filter(slug__in=[authorize, invalidate]).count() == 2
                and ScopeMapping.objects.filter(managed__in=scopes).count() == 3
                and User.objects.filter(username="akadmin").exists()):
            return key
        time.sleep(2)
    raise RuntimeError("Authentik default flows, scopes or certificate unavailable")


@transaction.atomic
def configure(key):
    group, _ = Group.objects.get_or_create(name="alloyium-engineering")
    if group.is_superuser:
        raise RuntimeError("Engineering cannot be an administrator group")
    for item in cfg["users"]:
        username = item["username"]
        user, created = User.objects.get_or_create(
            username=username,
            defaults={"uuid": UUID(item["id"]), "name": username.title(),
                      "email": username + "@example.test", "is_active": True},
        )
        if str(user.uuid) != item["id"]:
            raise RuntimeError("Refusing to link an existing account by name")
        if created:
            accounts = json.loads((root / "accounts.json").read_text())
            password = next(u["password"] for u in accounts if u["username"] == username)
            PasswordDevice.set_password(user, password, signal=False)
            user.groups.add(group)

    # A completed, unclaimed installation must have usable local credentials.
    backend = InbuiltBackend()
    for account in json.loads((root / "accounts.json").read_text()):
        if account["username"] == "forge-owner":
            continue
        if not backend.authenticate(None, **account):
            raise RuntimeError("Initial identity verification failed")

    for slug, callback in [
        ("alloyium", cfg["origin"] + "/auth/callback"),
        ("forgejo", "http://forgejo.localhost:3000/user/oauth2/authentik/callback"),
    ]:
        redirects = [{"matching_mode": "strict", "url": callback,
                      "redirect_uri_type": "authorization"}]
        if slug == "alloyium":
            redirects.append({"matching_mode": "strict", "url": cfg["origin"] + "/",
                              "redirect_uri_type": "logout"})
        provider, created = OAuth2Provider.objects.get_or_create(
            client_id=slug,
            defaults={
                "name": "SDLC " + slug,
                "client_secret": cfg[slug],
                "authorization_flow": Flow.objects.get(slug=authorize),
                "invalidation_flow": Flow.objects.get(slug=invalidate),
                "grant_types": [GrantType.AUTHORIZATION_CODE],
                "sub_mode": SubModes.USER_UUID,
                "signing_key": key,
                "_redirect_uris": redirects,
            },
        )
        if not created and provider.client_secret != cfg[slug]:
            raise RuntimeError("OIDC client already owned by another installation")
        provider.property_mappings.set(ScopeMapping.objects.filter(managed__in=scopes))
        app, _ = Application.objects.get_or_create(
            slug=slug, defaults={"name": slug.title(), "provider": provider},
        )
        if app.provider_id != provider.pk:
            raise RuntimeError("OIDC application conflict")
        PolicyBinding.objects.get_or_create(target=app, group=group, order=0)


if ready.exists():
    if any(not User.objects.filter(uuid=u["id"]).exists() for u in cfg["users"]):
        raise RuntimeError("Restore the matching authentik database")
    print("Using existing authentik installation.")
else:
    configure(defaults())
    ready.touch()
    print("Provisioned Authentik OIDC for Alloyium and Forgejo.")
