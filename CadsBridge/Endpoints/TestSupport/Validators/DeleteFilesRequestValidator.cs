using CadsBridge.Endpoints.TestSupport.Requests;
using CadsBridge.Infrastructure.DataLoad.Sources.Parsers;
using CadsBridge.Infrastructure.TestSupport.Constants;
using FluentValidation;

namespace CadsBridge.Endpoints.TestSupport.Validators;

public class DeleteFilesRequestValidator : AbstractValidator<DeleteFilesRequest>
{
    public DeleteFilesRequestValidator()
    {
        RuleLevelCascadeMode = CascadeMode.Stop;

        RuleFor(x => x.FileName)
            .NotNull()
            .Matches(TestSupportConstants.ValidE2EFilenamePattern())
            .WithMessage(TestSupportConstants.FilenameFormatErrorMessage)
            .Must(x => CtsmFilenameParser.TryParse(x, out _))
            .WithMessage(TestSupportConstants.FilenameFormatErrorMessage);
    }
}