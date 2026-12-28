IMAGE_W_TAG := $(shell grep "dockerImageTag =" build.gradle | cut -d\' -f2)
# released images don't have the .dev suffix
RELEASE_IMAGE_W_TAG := $(IMAGE_W_TAG:.dev=)

image:
	@echo IMAGE_W_TAG  $(IMAGE_W_TAG)
	./gradlew clean
	./gradlew dockerBuildImage

release:
	@echo RELEASE_IMAGE_W_TAG  $(RELEASE_IMAGE_W_TAG)
	./gradlew clean
	./gradlew dockerBuildImage
	docker tag $(IMAGE_W_TAG) $(RELEASE_IMAGE_W_TAG)
	docker tag $(IMAGE_W_TAG) pkoperek/cloudsimplus-gateway:latest
	docker push pkoperek/cloudsimplus-gateway:latest
	docker push $(RELEASE_IMAGE_W_TAG)
