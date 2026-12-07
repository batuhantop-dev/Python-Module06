from abc import ABC, abstractmethod


class TransformCapability(ABC):
    """An ability, deliberately NOT a Creature: only some entities have it."""

    def __init__(self) -> None:
        self.is_transformed: bool = False

    @abstractmethod
    def transform(self) -> str:
        """Switch to the transformed state and return a message."""

    @abstractmethod
    def revert(self) -> str:
        """Go back to the normal state and return a message."""
