package fr.razanakoto.dimby.dump.dto;

import lombok.Builder;

import java.time.LocalDate;
import java.util.List;
import java.util.UUID;

@Builder
public record UserDto(
        UUID id,
        String lastname,
        String firstname,
        String originalId,
        LocalDate birthDate,
        long createdAt,
        List<String> hobbies) {
}
