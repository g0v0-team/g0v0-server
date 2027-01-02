from dataclasses import dataclass
from enum import Enum
from typing import Any, NamedTuple

from app.log import log

logger = log("Exception")


class ErrorEntry(NamedTuple):
    """An error entry tuple for typing and documentation purposes."""

    message: str
    status_code: int
    fallback: str


class ErrorType(Enum):
    """
    All possible error types that could be passed to the client.

    Each entry is a tuple of the message key, status code and fallback message,
    which should match the arguments of ``ErrorEntry``.

    Remember to keep this enum in sync with frontend l10n implementation.
    """

    # Default / Undisclosed
    UNKNOWN = ErrorEntry("unknown", 500, "Something bad has happened, please try again later.")
    INTERNAL = ErrorEntry("internal_error", 500, "Something has gone wrong on our side, please try again later.")

    # Auth & tokens
    NOT_AUTHENTICATED = ErrorEntry("not_authenticated", 401, "Not authenticated")
    INVALID_OR_EXPIRED_TOKEN = ErrorEntry("invalid_or_expired_token", 401, "Invalid or expired token")
    INSUFFICIENT_SCOPE = ErrorEntry("insufficient_scope", 403, "Insufficient scope")
    USER_NOT_VERIFIED = ErrorEntry("user_not_verified", 401, "User not verified")
    MISSING_API_KEY = ErrorEntry("missing_api_key", 401, "Missing API key")
    INVALID_API_KEY = ErrorEntry("invalid_api_key", 401, "Invalid API key")
    SESSION_FALLBACK_UNNEEDED = ErrorEntry(
        "session_fallback_unneeded", 400, "Fallback is unnecessary for the current session"
    )
    VERIFICATION_FAILED = ErrorEntry("verification_failed", 401, "Verification failed")
    TOTP_UNAVAILABLE_SWITCHED_TO_MAIL = ErrorEntry(
        "totp_unavailable_switched_to_mail", 401, "User TOTP is unavailable, switched to email verification"
    )
    VERIFICATION_REISSUE_UNAVAILABLE = ErrorEntry(
        "verification_reissue_unavailable",
        400,
        "Verification code cannot be reissued for the current session",
    )

    # Not found
    NOT_FOUND = ErrorEntry("not_found", 404, "Not found")
    USER_NOT_FOUND = ErrorEntry("user_not_found", 404, "User not found")
    TARGET_USER_NOT_FOUND = ErrorEntry("target_user_not_found", 404, "Target user not found")
    BEATMAP_NOT_FOUND = ErrorEntry("beatmap_not_found", 404, "Beatmap not found")
    BEATMAPSET_NOT_FOUND = ErrorEntry("beatmapset_not_found", 404, "Beatmapset not found")
    SCORE_NOT_FOUND = ErrorEntry("score_not_found", 404, "Score not found")
    SCORE_TOKEN_NOT_FOUND = ErrorEntry("score_token_not_found", 404, "Score token not found")
    ROOM_NOT_FOUND = ErrorEntry("room_not_found", 404, "Room not found")
    PLAYLIST_NOT_FOUND = ErrorEntry("playlist_not_found", 404, "Playlist not found")
    PLAYLIST_ITEM_NOT_FOUND = ErrorEntry("playlist_item_not_found", 404, "Playlist item not found")
    REPLAY_FILE_NOT_FOUND = ErrorEntry("replay_file_not_found", 404, "Replay file not found")
    CHANNEL_NOT_FOUND = ErrorEntry("channel_not_found", 404, "Channel not found")
    YOU_ARE_NOT_IN_CHANNEL = ErrorEntry("you_are_not_in_channel", 404, "You are not in this channel")
    TAG_NOT_FOUND = ErrorEntry("tag_not_found", 404, "Tag not found")
    RELATIONSHIP_NOT_FOUND = ErrorEntry("relationship_not_found", 404, "Relationship not found")
    TEAM_NOT_FOUND = ErrorEntry("team_not_found", 404, "Team not found")
    LEADER_NOT_FOUND = ErrorEntry("leader_not_found", 404, "Leader not found")
    LEADER_NOT_TEAM_MEMBER = ErrorEntry("leader_not_team_member", 404, "Leader is not a member of the team")
    USER_NOT_TEAM_MEMBER = ErrorEntry("user_not_team_member", 404, "User is not a member of the team")
    JOIN_REQUEST_NOT_FOUND = ErrorEntry("join_request_not_found", 404, "Join request not found")
    OAUTH_APP_NOT_FOUND = ErrorEntry("oauth_app_not_found", 404, "OAuth app not found")
    API_KEY_NOT_FOUND = ErrorEntry("api_key_not_found", 404, "API key not found")
    AUDIO_PREVIEW_NOT_FOUND = ErrorEntry("audio_preview_not_found", 404, "Audio preview not found for this beatmapset")
    AUDIO_PREVIEW_NOT_AVAILABLE = ErrorEntry(
        "audio_preview_not_available",
        404,
        "Audio preview not available for this beatmapset",
    )
    SESSION_NOT_FOUND = ErrorEntry("session_not_found", 404, "Session not found")
    TRUSTED_DEVICE_NOT_FOUND = ErrorEntry("trusted_device_not_found", 404, "Trusted device not found")
    ACHIEVEMENT_NOT_FOUND = ErrorEntry("achievement_not_found", 404, "Achievement not found")
    SCREENSHOT_NOT_FOUND = ErrorEntry("screenshot_not_found", 404, "Screenshot not found")

    # Validation / bad request
    INVALID_REQUEST = ErrorEntry("invalid_request", 400, "Invalid request")
    FIELDS_MISSING = ErrorEntry("fields_missing", 422, "The following fields are required: {required}")
    FIELDS_INVALID = ErrorEntry("fields_invalid", 422, "The following fields are invalid or missing: {args}")
    INVALID_RULESET_ID = ErrorEntry("invalid_ruleset_id", 422, "Invalid ruleset ID")
    INVALID_BEATMAPSET_TYPE = ErrorEntry("invalid_beatmapset_type", 422, "Invalid beatmapset type")
    UNSUPPORTED_BEATMAPSET_SEARCH_FILTER = ErrorEntry(
        "unsupported_beatmapset_search_filter",
        400,
        "These beatmap search filters are not supported on this server: {args}",
    )
    BEATMAP_LOOKUP_ARGS_MISSING = ErrorEntry(
        "beatmap_lookup_args_missing",
        422,
        "At least one of 'id', 'checksum', or 'filename' must be provided.",
    )
    BEATMAPSET_IDS_TOO_MANY = ErrorEntry("beatmapset_ids_too_many", 413, "beatmapset_ids cannot exceed 50 items")

    # Keeping the original message as the lazer client needs it
    INVALID_CLIENT_HASH = ErrorEntry("invalid_client_hash", 422, "invalid client hash")
    INVALID_OR_MISSING_BEATMAP_HASH = ErrorEntry(
        "invalid_or_missing_beatmap_hash", 422, "invalid or missing beatmap_hash"
    )

    RULESET_VERSION_CHECK_FAILED = ErrorEntry("ruleset_version_check_failed", 422, "Ruleset version check failed")
    CANNOT_CALCULATE_DIFFICULTY = ErrorEntry(
        "cannot_calculate_difficulty",
        422,
        "Cannot calculate difficulty for the specified ruleset",
    )
    YOU_CANNOT_END_ROOM = ErrorEntry("you_cannot_end_room", 403, "You cannot end this room")
    YOU_CANNOT_LET_OTHERS_JOIN_OR_REMOVE = ErrorEntry(
        "you_cannot_let_others_join_or_remove",
        403,
        "You cannot let others join or remove from this room",
    )
    ROOM_HAS_ENDED = ErrorEntry("room_has_ended", 400, "Room has ended")
    ROOM_ENDED_CANNOT_ACCEPT_NEW = ErrorEntry(
        "room_ended_cannot_accept_new",
        410,
        "Room has ended and cannot accept new participants",
    )
    YOU_CANNOT_END_REALTIME_ROOM = ErrorEntry(
        "you_cannot_end_realtime_room_by_api", 403, "You cannot end a realtime room by API"
    )
    YOU_CANNOT_JOIN_OR_LEAVE_REALTIME_ROOM_BY_API = ErrorEntry(
        "you_cannot_join_or_leave_realtime_room_by_api",
        403,
        "You cannot join or leave a realtime room by API",
    )

    # Score submission
    SCORE_TOKEN_USER_MISMATCH = ErrorEntry("score_token_user_mismatch", 403, "Score token user mismatch")
    SCORE_TOKEN_PLAYLIST_ITEM_MISMATCH = ErrorEntry(
        "score_token_playlist_item_mismatch",
        403,
        "Score token playlist item mismatch",
    )
    SCORE_TOKEN_ROOM_MISMATCH = ErrorEntry("score_token_room_mismatch", 403, "Score token room mismatch")

    # Playlists
    PLAYLIST_EMPTY_ON_CREATION = ErrorEntry(
        "playlist_empty_on_creation",
        422,
        "At least one playlist item is required to create a room",
    )
    MISSING_BEATMAP_ID_PLAYLIST = ErrorEntry(
        "missing_beatmap_id_playlist", 422, "beatmap_id is missing for some playlist items"
    )
    RULESET_MISMATCH_PLAYLIST_ITEM = ErrorEntry(
        "ruleset_mismatch_playlist_item", 422, "Ruleset mismatch in playlist item"
    )
    BEATMAP_ID_MISMATCH_PLAYLIST_ITEM = ErrorEntry(
        "beatmap_id_mismatch_playlist_item",
        422,
        "Beatmap ID mismatch in playlist item",
    )
    BEATMAPSET_MISMATCH_PLAYLIST_ITEM = ErrorEntry(
        "beatmapset_mismatch_playlist_item",
        422,
        "Beatmapset mismatch in playlist item",
    )
    REQUIRED_MODS_MISSING = ErrorEntry(
        "required_mods_missing",
        422,
        "Required mods are missing for this playlist item",
    )
    PLAYLIST_SCORE_VERSION_MISMATCH = ErrorEntry(
        "playlist_score_version_mismatch",
        422,
        "Score version does not match the playlist item's required scoring version",
    )
    PLAYLIST_ITEM_EXPIRED = ErrorEntry("playlist_item_expired", 400, "Playlist item has expired")
    PLAYLIST_ITEM_ALREADY_PLAYED = ErrorEntry(
        "playlist_item_already_played", 400, "Playlist item has already been played"
    )
    PLAYLIST_WIN_CONDITION_INVALID = ErrorEntry(
        "playlist_win_condition_invalid",
        422,
        "Invalid win condition for playlist item (maybe freestyle is enabled?)",
    )

    SCORE_NOT_PINNED = ErrorEntry("score_not_pinned", 400, "Score is not pinned")
    BEATMAPSET_RATING_FORBIDDEN = ErrorEntry("beatmapset_rating_forbidden", 403, "User Cannot Rate This Beatmapset")
    BEATMAPSET_HAS_BEEN_RATED = ErrorEntry("beatmapset_has_been_rated", 403, "You've already rated this beatmap set")
    BEATMAPSET_HAS_NOT_BEEN_PLAYED = ErrorEntry(
        "beatmapset_has_not_been_played", 403, "You have not played this beatmap set yet"
    )
    MAX_ATTEMPTS_REACHED = ErrorEntry(
        "max_attempts_reached", 422, "You have reached the maximum attempts for this room"
    )

    # File / IO
    FILE_SIZE_EXCEEDS_LIMIT = ErrorEntry("file_size_exceeds_limit", 422, "File size exceeds the limit")
    FILE_EMPTY = ErrorEntry("file_empty", 422, "File cannot be empty")
    INVALID_IMAGE_FORMAT = ErrorEntry("invalid_image_format", 422, "Invalid image format")
    IMAGE_DIMENSIONS_EXCEED_LIMIT = ErrorEntry(
        "image_dimensions_exceed_limit", 422, "Image dimensions exceed the limit of {args}"
    )
    ERROR_PROCESSING_IMAGE = ErrorEntry("error_processing_image", 422, "Error processing image: {args}")
    AUDIO_FILE_TOO_LARGE = ErrorEntry("audio_file_too_large", 413, "Audio file too large")

    # Profile / user settings
    INVALID_PROFILE_ORDER = ErrorEntry("invalid_profile_order", 422, "Invalid profile order")
    INVALID_PROFILE_COLOUR_HEX = ErrorEntry("invalid_profile_colour_hex", 422, "Invalid profile colour hex value")
    INVALID_USERNAME = ErrorEntry("invalid_username", 403, "Invalid username")
    USERNAME_EXISTS = ErrorEntry("username_exists", 409, "Username Exists")
    NAME_ALREADY_EXISTS = ErrorEntry("name_already_exists", 409, "Name already exists")
    SHORT_NAME_ALREADY_EXISTS = ErrorEntry("short_name_already_exists", 409, "Short name already exists")
    JOIN_REQUEST_ALREADY_EXISTS = ErrorEntry("join_request_already_exists", 409, "Join request already exists")
    USER_ALREADY_TEAM_MEMBER = ErrorEntry("user_already_team_member", 409, "User is already a member of the team")
    NOT_TEAM_LEADER = ErrorEntry("not_team_leader", 403, "You are not the team leader")
    ALREADY_IN_TEAM = ErrorEntry("already_in_team", 403, "You are already in a team")
    CANNOT_LEAVE_AS_TEAM_LEADER = ErrorEntry(
        "cannot_leave_as_team_leader",
        403,
        "You cannot leave because you are the team leader",
    )
    CANNOT_DELETE_CURRENT_SESSION = ErrorEntry(
        "cannot_delete_current_session", 422, "Cannot delete the current session"
    )
    CANNOT_DELETE_CURRENT_TRUSTED_DEVICE = ErrorEntry(
        "cannot_delete_current_trusted_device",
        422,
        "Cannot delete the current trusted device",
    )
    CANNOT_CHECK_RELATIONSHIP_WITH_SELF = ErrorEntry(
        "cannot_check_relationship_with_self",
        422,
        "Cannot check relationship with yourself",
    )
    CANNOT_ADD_RELATIONSHIP_TO_SELF = ErrorEntry(
        "cannot_add_relationship_to_self", 422, "Cannot add relationship to yourself"
    )
    RELATIONSHIP_TYPE_MISMATCH = ErrorEntry("relationship_type_mismatch", 422, "Relationship type mismatch")

    # TOTP
    TOTP_ALREADY_ENABLED = ErrorEntry("totp_already_enabled", 422, "TOTP is already enabled for this user")
    TOTP_CODE_REQUIRED = ErrorEntry(
        "totp_code_required",
        422,
        "TOTP code is required. Please provide 6-digit code or backup code.",
    )
    NO_TOTP_SETUP_OR_INVALID_DATA = ErrorEntry(
        "no_totp_setup_or_invalid_data", 422, "No TOTP setup in progress or invalid data"
    )
    TOO_MANY_FAILED_ATTEMPTS = ErrorEntry(
        "too_many_failed_attempts", 422, "Too many failed attempts. Please start over."
    )
    INVALID_TOTP_CODE = ErrorEntry("invalid_totp_code", 403, "Invalid TOTP code")
    INVALID_TOTP_FORMAT = ErrorEntry(
        "invalid_totp_format",
        422,
        "Invalid TOTP code format. Expected 6-digit code or {args}-character backup code.",
    )
    TOTP_NOT_ENABLED = ErrorEntry("totp_not_enabled", 422, "TOTP is not enabled for this user")
    INVALID_TOTP_OR_BACKUP_CODE = ErrorEntry("invalid_totp_or_backup_code", 403, "Invalid TOTP code or backup code")

    # Forbidden
    FORBIDDEN = ErrorEntry("forbidden", 403, "You are not permitted to perform this action")
    PASSWORD_INCORRECT = ErrorEntry("password_incorrect", 403, "Current password is incorrect")
    PASSWORD_REQUIRED = ErrorEntry("password_required", 422, "Password required")
    INVALID_PASSWORD = ErrorEntry("invalid_password", 403, "Invalid password")
    ROOM_PASSWORD_REQUIRED = ErrorEntry("room_password_required", 403, "Password required")
    ROOM_INVALID_PASSWORD = ErrorEntry("room_invalid_password", 403, "Invalid password")
    FORBIDDEN_NOT_OWNER = ErrorEntry("forbidden_not_owner", 403, "Forbidden: Not the owner of this app")
    REDIRECT_URI_NOT_ALLOWED = ErrorEntry("redirect_uri_not_allowed", 403, "Redirect URI not allowed for this client")

    # Account restriction
    ACCOUNT_RESTRICTED = ErrorEntry(
        "account_restricted", 403, "Your account is restricted and cannot perform this action."
    )
    MESSAGING_RESTRICTED = ErrorEntry("messaging_restricted", 403, "You are restricted from sending messages.")

    # Password & OAuth
    # General error for client not providing enough information or being malformed
    INVALID_AUTH_CLIENT = ErrorEntry("invalid_auth_client", 401, "Invalid client credentials")
    MISMATCH_SCOPE = ErrorEntry("mismatch_scope", 422, "The requested scope does not match the client's allowed scopes")

    INCORRECT_SIGNIN = ErrorEntry("incorrect_signin", 403, "Incorrect sign-in")
    INVALID_SCOPE = ErrorEntry(
        "invalid_scope",
        422,
        "The requested scope is invalid, unknown, "
        "or malformed. The client may not request "
        "more than one scope at a time.",
    )
    SIGNIN_INFO_REQUIRED = ErrorEntry("signin_info_required", 422, "Username and password required")
    PASSWORD_TOO_SHORT = ErrorEntry("password_too_short", 400, "Password must be at least 6 characters")
    PASSWORD_RESET_CODE_INVALID = ErrorEntry("password_reset_code_invalid", 400, "Verification code invalid or expired")
    INVALID_VERIFICATION_TOKEN = ErrorEntry("invalid_verification_token", 422, "Invalid or expired verification token")
    REFRESH_TOKEN_REQUIRED = ErrorEntry("refresh_token_required", 422, "Refresh token required")

    # Generic HTTP / infrastructure
    RATE_LIMITED = ErrorEntry("rate_limited", 429, "Too many requests. Please try again later.")
    SERVICE_UNAVAILABLE = ErrorEntry(
        "service_unavailable", 503, "Service temporarily unavailable, please try again later."
    )
    EMAIL_SEND_FAILED = ErrorEntry("email_send_failed", 503, "Failed to send the email. Please try again later.")
    INVALID_REFRESH_TOKEN = ErrorEntry("invalid_refresh_token", 403, "Invalid refresh token")
    AUTH_CODE_REQUIRED = ErrorEntry("auth_code_required", 422, "Authorization code required")
    INVALID_AUTH_CODE = ErrorEntry("invalid_auth_code", 403, "Invalid authorization code")
    SCOPE_NOT_ALLOWED = ErrorEntry("scope_not_allowed", 422, "Scope not allowed for this method")

    # Beatmap / proxy services
    NO_DOWNLOAD_ENDPOINTS_AVAILABLE = ErrorEntry(
        "no_download_endpoints_available", 503, "No download endpoints available"
    )
    FAILED_CONNECT_OSU_SERVERS = ErrorEntry("failed_connect_osu_servers", 503, "Failed to connect to osu! servers")
    INTERNAL_ERROR_FETCHING_AUDIO = ErrorEntry(
        "internal_error_fetching_audio", 500, "Internal server error while fetching audio"
    )


RESERVED_ERROR_KEYS = frozenset({"error", "msg_key", "error_description"})


@dataclass
class RequestError(Exception):
    """
    A wrapper for major API errors to simplify response composition.

    The message of the error can be formatted by declaring a list `args` in the `details` argument,
    and can be accessed via `formatted_message`.

    Attributes:
        msg_key (str): The key of the error message for localization.
        status_code (int): The status code should be responded, defaults to 422 to match osu!api's behavior.
        message (str): The fallback message for clients without localization support.
        details (dict[str, Any]): Extra fields merged into the response body.
        oauth_error_code (str | None): OAuth 2 machine-readable error code. When set the response keeps the
            OAuth body format: `error` carries the code and `error_description` the readable message.

    Args:
        error_type (ErrorType): The error type to initialize from.
        details (dict[str, Any] | None): Details to include in the response.
        status_code (int | None): Overrides the default one given by the error type.
        headers (dict[str, str] | None): Will be attached to the response header.
        message (str | None): Verbatim client-facing message overriding the ErrorType fallback.
            Use this instead of putting an `error` key into `details`.
        oauth_error_code (str | None): OAuth 2 error code for OAuth endpoints.
    """

    status_code: int
    msg_key: str
    message: str
    details: dict[str, Any]
    headers: dict[str, str] | None = None
    oauth_error_code: str | None = None
    _message_override: bool = False

    @property
    def formatted_message(self) -> str:
        if self._message_override:
            return self.message
        try:
            return self.message.format(**self.details)
        # The argument list doesn't exist
        except KeyError:
            return self.message
        except (IndexError, ValueError) as e:
            logger.error(f"Error while formatting error message: {e}")
            return self.message

    def __init__(
        self,
        error_type: ErrorType,
        details: dict[str, Any] | None = None,
        *,
        status_code: int | None = None,
        headers: dict[str, str] | None = None,
        message: str | None = None,
        oauth_error_code: str | None = None,
    ):
        value: ErrorEntry = error_type.value
        self.status_code = status_code if status_code is not None else value.status_code
        self.msg_key = value.message
        self.message = message or value.fallback
        self._message_override = bool(message)
        self.headers = headers
        self.oauth_error_code = oauth_error_code

        # Optional details
        self.details = details or {}
        reserved = RESERVED_ERROR_KEYS.intersection(self.details)
        if reserved:
            raise ValueError(f"RequestError details must not contain reserved keys: {sorted(reserved)}")

    def __repr__(self):
        return f"<RequestError '{self.msg_key}', code={self.status_code}>"


def build_error_payload(error: RequestError) -> dict[str, Any]:
    """Serialize a RequestError into the JSON body shared by all HTTP error handlers."""
    content: dict[str, Any] = {
        "error": error.formatted_message,
        "msg_key": error.msg_key,
    }

    if error.oauth_error_code is not None:
        content["error"] = error.oauth_error_code
        content["error_description"] = error.formatted_message

    for key, value in error.details.items():
        if key in RESERVED_ERROR_KEYS:
            continue
        content[key] = value

    return content


class FieldMissingError(RequestError):
    """
    Indicates that one or more required fields are missing in client's request.

    Args:
        required (list[str]): Names of required fields.
    """

    def __init__(self, required: list[str]):
        super().__init__(ErrorType.FIELDS_MISSING, {"required": required})

    def __repr__(self):
        return f"<FieldMissingError, requires={self.details['required']}>"
