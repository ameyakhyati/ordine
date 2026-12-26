import asyncio
import os
import sys

from sqlalchemy import select

from app.auth.jwt import hash_password
from app.database import AsyncSessionLocal, engine
from app.models.user import User, UserRole


async def seed_admin() -> None:
    email = os.environ.get("ADMIN_EMAIL", "").strip().lower()
    password = os.environ.get("ADMIN_PASSWORD", "")
    name = os.environ.get("ADMIN_NAME", "Ordine Admin").strip()

    if not email or len(password) < 8:
        print(
            "Set ADMIN_EMAIL and ADMIN_PASSWORD (min 8 chars) before running.",
            file=sys.stderr,
        )
        sys.exit(1)

    async with AsyncSessionLocal() as db:
        result = await db.execute(select(User).where(User.email == email))
        existing = result.scalar_one_or_none()
        if existing is not None:
            if existing.role != UserRole.ADMIN:
                print(
                    f"Error: {email} already exists with role '{existing.role.value}'.",
                    file=sys.stderr,
                )
                sys.exit(1)
            existing.password_hash = hash_password(password)
            existing.name = name
            await db.commit()
            print(f"Updated existing admin account: {existing.id} ({email})")
        else:
            admin = User(
                role=UserRole.ADMIN,
                name=name,
                email=email,
                password_hash=hash_password(password),
            )
            db.add(admin)
            await db.commit()
            print(f"Created admin account: {admin.id} ({email})")

    await engine.dispose()


if __name__ == "__main__":
    asyncio.run(seed_admin())