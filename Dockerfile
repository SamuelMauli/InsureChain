FROM apache/spark:3.5.1

USER root

WORKDIR /app

# Instala o Poetry
RUN pip install poetry

COPY pyproject.toml poetry.lock /app/

# Instala dependências e garante que o ambiente virtual não seja criado
RUN poetry config virtualenvs.create false && poetry install --no-interaction --no-ansi --no-root

COPY . /app/

# O usuário padrão da imagem oficial é o 185
USER 185
