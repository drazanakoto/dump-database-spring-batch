package fr.razanakoto.dimby.dump.batch.user;

import fr.razanakoto.dimby.dump.dto.UserDto;
import fr.razanakoto.dimby.dump.dto.UserEntity;
import fr.razanakoto.dimby.dump.proto.user.User;
import org.jspecify.annotations.Nullable;
import org.springframework.batch.infrastructure.item.ItemProcessor;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.time.LocalDate;
import java.util.UUID;

@Component
public class UserProtoItemProcessor implements ItemProcessor<User, UserEntity> {
    private final ObjectMapper objectMapper = new ObjectMapper();

    @Override
    public @Nullable UserEntity process(User item) {
        return UserEntity.builder()
                .id(UUID.fromString(item.getId()))
                .lastname(item.getLastname())
                .firstname(item.getFirstname())
                .birthDate(LocalDate.parse(item.getBirthDate()))
                .hobbies(objectMapper.writeValueAsString(item.getHobbiesList()))
                .originalId(item.getOriginalId())
                .createdAt(item.getCreatedAt())
                .build();
    }
}
