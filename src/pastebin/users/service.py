from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from pastebin.core.config import Settings
from pastebin.core.errors import ConflictError, InvalidCredentialsError
from pastebin.core.security import (
    burn_login_time_async,
    create_access_token,
    hash_password_async,
    verify_password_async,
)
from pastebin.db.errors import unique_violation_constraint
from pastebin.users.models import User
from pastebin.users.repository import UserRepository
from pastebin.users.schemas import TokenResponse, UserLogin, UserRegister


class EmailTakenError(ConflictError):
    code = "email_taken"
    message = "Email is already registered."


def normalize_email(email: str) -> str:
    return email.strip().lower()


class UserService:
    def __init__(
        self, session: AsyncSession, repository: UserRepository, settings: Settings
    ) -> None:
        self.session = session
        self.repository = repository
        self.settings = settings

    async def register(self, data: UserRegister) -> User:
        user = User(
            email=normalize_email(data.email),
            password_hash=await hash_password_async(data.password),
        )
        try:
            async with self.session.begin():
                await self.repository.add(user)
        except IntegrityError as exc:
            if unique_violation_constraint(exc) == "users_email_key":
                raise EmailTakenError from exc
            raise
        return user

    async def login(self, data: UserLogin) -> TokenResponse:
        user = await self.repository.get_by_email(normalize_email(data.email))
        if user is None:
            await burn_login_time_async(data.password)
            raise InvalidCredentialsError
        if not await verify_password_async(data.password, user.password_hash):
            raise InvalidCredentialsError
        token = create_access_token(
            user.id,
            self.settings.jwt_secret.get_secret_value(),
            self.settings.jwt_ttl_seconds,
        )
        return TokenResponse(access_token=token, expires_in=self.settings.jwt_ttl_seconds)
